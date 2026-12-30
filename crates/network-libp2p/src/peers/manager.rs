//! Manage peer connection status and reputation.

use super::{
    admission::{AdmissionPolicy, AdmissionStatus},
    all_peers::AllPeers,
    behavior::DiscoveryRefusal,
    cache::BannedPeerCache,
    peer::MAX_MULTIADDRS_PER_PEER,
    public_share::PublicConnectionShare,
    status::NewConnectionStatus,
    tracked::{
        EntrySource, SwarmAdmissionSnapshot, TrackedEntry, TrackedKeys, TrackedSlot,
        MAX_TRACKED_KEYS,
    },
    types::{ConnectionDirection, ConnectionType, DialRequest, LookupClass, PeerAction},
    PeerEvent, PeerExchangeMap, Penalty,
};
use crate::{
    diagnostics::{bounded_error, bounded_reply_error as error, bounded_warn},
    error::NetworkError,
    metrics::PeerManagerMetrics,
    peers::status::ConnectionStatus,
    send_or_log_error,
    source_admission::{AdmissionError, SourceAdmissionBudget, SourceConnections},
    types::{CommitteeRpcSnapshot, NetworkInfo, NetworkResult, RpcInfo},
};
use libp2p::{
    core::ConnectedPoint, kad::PeerInfo, multiaddr::Protocol, swarm::ConnectionId, Multiaddr,
    PeerId,
};
use lru::LruCache;
use rand::seq::IteratorRandom as _;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    net::IpAddr,
    num::NonZeroUsize,
    sync::Arc,
    task::Context,
    time::Duration,
};
use tn_config::{AdmissionConfig, AdmissionMode, PeerConfig};
use tn_types::{now, BlsPublicKey, P2pNode};
use tokio::{sync::oneshot, time::Instant};
use tracing::{debug, trace};

#[cfg(test)]
#[path = "../tests/peer_manager.rs"]
mod peer_manager;

#[cfg(test)]
#[path = "../tests/admission.rs"]
mod admission_tests;

#[cfg(test)]
#[path = "../tests/listen_failure.rs"]
mod listen_failure_tests;

#[cfg(test)]
#[path = "../tests/tracked_keys.rs"]
mod tracked_keys_tests;

/// Initial delay and polling resolution for configured hub reconnects.
const TRUSTED_RETRY_INITIAL: Duration = Duration::from_secs(1);
/// Maximum delay during a hub outage, independent of unrelated connected peers.
const TRUSTED_RETRY_MAX: Duration = Duration::from_secs(60);
/// Maximum delay between kad lookups for one configured hub whose record stays unresolved.
const TRUSTED_LOOKUP_MAX: Duration = Duration::from_secs(30 * 60);
/// Initial delay between kad lookups for one tracked key whose record stays unresolved.
const TRACKED_LOOKUP_INITIAL: Duration = Duration::from_secs(30);
/// Maximum delay between kad lookups for one tracked key whose record stays unresolved.
const TRACKED_LOOKUP_MAX: Duration = Duration::from_secs(30 * 60);
/// Maximum tracked keys looked up per heartbeat, so a cold start spreads its queries over ticks.
const TRACKED_LOOKUPS_PER_HEARTBEAT: usize = 16;
/// How long discovery and the dials the peer manager did not request leave a peer alone after a
/// dial to it failed, or after a connection this node opened to it closed within
/// [`FRESH_CONNECTION_WINDOW`] (#1910).
///
/// The peer manager's own dials (bootstrap, trusted and committee dials) are not held, and a
/// connection to the peer in either direction ends the back-off. Expiry runs on the heartbeat, so
/// the back-off lasts up to one heartbeat longer.
const DIAL_FAILURE_BACKOFF: Duration = Duration::from_secs(120);
/// Peers held in the dial back-off at once. On overflow the oldest entry is released early.
const MAX_DIAL_BACKOFF_PEERS: usize = 1024;
/// An outbound connection that closes this soon after it was established backs its peer off as a
/// failed dial would: a peer that admits only listed identities closes it right after the
/// handshake.
const FRESH_CONNECTION_WINDOW: Duration = Duration::from_secs(10);

/// One bounded reconnect schedule per configured hub in this swarm.
#[derive(Debug)]
struct TrustedDial {
    /// The operator's expected identity and address, never replaced by discovery.
    info: NetworkInfo,
    /// Earliest time a disconnected peer may be retried.
    next_attempt: Instant,
    /// Exponential delay for the next failed attempt.
    backoff: Duration,
    /// Earliest time the next kad lookup for an unresolved record may start.
    lookup_next: Instant,
    /// Exponential delay between kad lookups while the record stays unresolved.
    lookup_backoff: Duration,
}

/// Minimum time between two charges to one peer for requests it sends while unidentified.
///
/// An honest peer can send many requests before this node holds its signed record, so the charge
/// follows how long the peer stays unidentified and not how many requests it sends. The node pulls
/// the record when the connection opens, and retries a failed pull one to two heartbeats after the
/// last attempt. At the default scores a peer that sends all the time reaches the disconnect
/// threshold after 22 or 23 charges, which take a little under two minutes and leave room for one
/// to three retries.
///
/// The value has to stay well below the score half-life. Decay gives back part of the score
/// between charges, and at one charge per default heartbeat (30 seconds) the score levels off at
/// about -15 and never reaches the threshold.
pub(crate) const UNIDENTIFIED_CHARGE_INTERVAL: Duration = Duration::from_secs(5);

/// Maximum peers whose last charge for an unidentified request is remembered.
///
/// A peer evicted from the cache is charged again on its next request, so filling the cache with
/// other identities never makes requests cheaper.
const MAX_UNIDENTIFIED_CHARGES: NonZeroUsize = NonZeroUsize::new(1024).expect("1024 is nonzero");

/// Tumbling window over which inbound kad `PutRecord` messages are counted per source.
const PUT_RECORD_RATE_WINDOW: Duration = Duration::from_secs(60);

/// Maximum tracked sources in each inbound kad rate-window map.
///
/// Entries survive disconnects until their budgets expire. At capacity, untracked sources are
/// denied until heartbeat expiry frees a slot, preserving live budgets under identity churn.
const MAX_RATE_WINDOWS: usize = 1024;

/// Maximum inbound kad `PutRecord` messages accepted from a single source per
/// [`PUT_RECORD_RATE_WINDOW`] before records from the source are shed.
///
/// This is the starvation bound: it caps the BLS verify + store write work one source can
/// place on the network task (~30 verifies per source-minute). Exceeding it sheds records
/// without penalizing the source, because honest traffic can cross this line.
///
/// Sized against kad *replication* fan-in, not against a source republishing its own
/// record. On every `record_replication_interval` tick (`kad_replication_interval`, 1h by
/// default) libp2p-kad re-puts every stored record whose publisher is **not** the local
/// node (`libp2p-kad::jobs::PutRecordJob::poll`), one iterative query per record, each
/// fanning out to the `replication_factor` (20) closest peers. The count one target sees
/// from one source per tick is therefore
/// ```text
///  N * min(1, replication_factor / R)
/// ```
///
/// where `N` is the source's stored-record count (~one row per node seen, capped by
/// `MemoryStoreConfig::max_records` = 1024) and `R` is the peer set the source's lookup
/// reaches. With healthy routing (`R >= replication_factor`) this is ~20 and Poisson
/// distributed; when a source's reach is small (bootstrap, partition heal, post-restart)
/// it degrades toward `N`.
///
/// This node disables that job (`configure_record_jobs`), but peers on earlier releases
/// still run it, so the bound keeps the upstream fan-in.
pub(crate) const MAX_PUT_RECORDS_PER_WINDOW: usize = 30;

/// Maximum records in an honest source's store, hence its replication fan-in per tick.
///
/// Mirrors `MemoryStoreConfig::default().max_records`, adopted by `KadStore::new`.
/// `test_put_record_penalty_threshold_above_honest_ceiling` pins the upstream default so a
/// dependency update cannot silently move the honest ceiling above the penalty threshold.
const KAD_MAX_STORED_RECORDS: usize = 1024;

/// Sustained inbound rate above which a source is scored, not merely shed.
///
/// Twice the honest store ceiling: libp2p drains its replication snapshot without pacing,
/// so a source with routing reach at or below the replication factor can send its entire
/// store to one target in a single window. Crossing this threshold incurs one severe
/// penalty per window until [`PUT_RECORD_DISCONNECT_THRESHOLD`] is exceeded.
pub(crate) const PUT_RECORD_PENALTY_THRESHOLD: usize = 2 * KAD_MAX_STORED_RECORDS;

/// Records per window above which every further message incurs a severe penalty.
///
/// Sixteen times the honest store ceiling. Repeated penalties drive a non-exempt source
/// through the existing disconnect and ban paths without waiting for another window.
pub(crate) const PUT_RECORD_DISCONNECT_THRESHOLD: usize = 8 * PUT_RECORD_PENALTY_THRESHOLD;

/// Tokens per second that refill the inbound kad `PutRecord` budget shared by untrusted
/// sources.
///
/// Honest steady fan-in is about 30 target peers times 20 replicated records per hour, less
/// than 0.2 records per second. Two per second is ten times that, and costs at most about
/// 2 ms of BLS verify work per second on the network task.
const PUT_RECORD_BUDGET_REFILL_PER_SEC: u32 = 2;

/// Capacity of the inbound kad `PutRecord` budget shared by untrusted sources.
///
/// Covers a restart: each target peer pushes its own record on connect, then record exchange
/// follows. Without this budget, [`MAX_RATE_WINDOWS`] sources at
/// [`MAX_PUT_RECORDS_PER_WINDOW`] per [`PUT_RECORD_RATE_WINDOW`] permit 512 verifies per
/// second, and 61,440 at one aligned window boundary. With it, untrusted sources together
/// get at most [`PUT_RECORD_BUDGET_REFILL_PER_SEC`] verifies per second and this many at one
/// instant.
const PUT_RECORD_BUDGET_BURST: u32 = 120;

/// Per-source inbound kad `PutRecord` rate window.
struct PutRecordWindow {
    /// Records counted from the source in the current window.
    count: usize,
    /// When the current window started.
    started: Instant,
    /// Whether the one-time penalty was assessed below the repeated-penalty ceiling.
    penalized: bool,
}

/// Token bucket for the inbound kad `PutRecord` verifies that all untrusted sources share.
///
/// Refills [`PUT_RECORD_BUDGET_REFILL_PER_SEC`] tokens per whole elapsed second, up to
/// [`PUT_RECORD_BUDGET_BURST`]. Each record that passes its per-source window takes one token.
struct PutRecordBudget {
    /// Verifies available now.
    tokens: u32,
    /// When tokens were last credited; a partial second carries over to the next refill.
    last_refill: Instant,
}

impl PutRecordBudget {
    /// A full budget as of `now`.
    fn new(now: Instant) -> Self {
        Self { tokens: PUT_RECORD_BUDGET_BURST, last_refill: now }
    }

    /// Credit the tokens earned since the last refill, then take one if any are left.
    ///
    /// Returns whether a token was taken.
    fn try_take(&mut self, now: Instant) -> bool {
        let secs = now.saturating_duration_since(self.last_refill).as_secs();
        let refill =
            u32::try_from(secs.saturating_mul(u64::from(PUT_RECORD_BUDGET_REFILL_PER_SEC)))
                .unwrap_or(u32::MAX);
        let tokens = self.tokens.saturating_add(refill).min(PUT_RECORD_BUDGET_BURST);
        self.last_refill = if tokens == PUT_RECORD_BUDGET_BURST {
            now
        } else {
            self.last_refill.checked_add(Duration::from_secs(secs)).unwrap_or(now)
        };
        let taken = tokens > 0;
        self.tokens = tokens.saturating_sub(u32::from(taken));
        taken
    }
}

/// Outcome of recording an inbound kad `PutRecord` against the per-source window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PutRecordRate {
    /// Under the shed threshold: process the record.
    Allowed,
    /// Per-source budget, shared budget, or tracking capacity exhausted: drop without
    /// penalizing the source.
    Shed,
    /// First crossing of the penalty threshold, or any message past the repeated-penalty
    /// ceiling: drop the record and penalize the source.
    Flooding,
}

/// Length of the sliding window over which inbound `AddProvider` messages from one
/// provider are counted.
const ADD_PROVIDER_RATE_WINDOW: Duration = Duration::from_secs(60);

/// Maximum inbound `AddProvider` messages honored per provider per
/// [`ADD_PROVIDER_RATE_WINDOW`]. Each swarm advertises its single provider key at startup
/// and republishes it every 12 hours by default, with no per-epoch re-announcement. Honest
/// traffic peaks at one message per peer per minute. Five admissions leave headroom for
/// startup colliding with a republish, reconnect churn, and timer jitter.
const MAX_ADD_PROVIDERS_PER_WINDOW: usize = 5;

/// An exact sliding window of one provider's admitted inbound `AddProvider` messages.
///
/// At most [`MAX_ADD_PROVIDERS_PER_WINDOW`] timestamps are retained, in arrival order.
/// Each admission expires separately after [`ADD_PROVIDER_RATE_WINDOW`], preventing a
/// fixed-window boundary from admitting a second burst while the first is still live.
struct AddProviderWindow {
    /// Admission times still charged to the provider's current sliding budget.
    admitted: VecDeque<Instant>,
}

/// The type to manage peers.
pub(crate) struct PeerManager {
    /// This swarm's own peer id.
    ///
    /// Used to recognise and ignore the node's own identity on the dial,
    /// discovery, connection, and penalty paths so a self-connection (e.g. a
    /// learned hairpin address routed back to our own id) is never dialed or
    /// scored. Primary and each worker run separate swarms with distinct
    /// keypairs, so each `PeerManager` holds exactly one local id.
    local_peer_id: PeerId,
    /// Local authenticated BLS identity for resolved-record accounting.
    local_bls_key: Option<BlsPublicKey>,
    /// Epoch-versioned connection policy and renewable lease.
    admission_policy: AdmissionPolicy,
    /// Age after which a cached window record is queried again on an accepted window update.
    /// A live owner re-signs its record every publication interval, so an older binding can
    /// belong to a retired network key. `None` disables the re-query.
    record_max_age: Option<Duration>,
    /// Explicit trusted/bootstrap grants, separate from pinned dial hints and reputation.
    admission_operator_peers: HashMap<BlsPublicKey, PeerId>,
    /// Config
    config: PeerConfig,
    /// Leases owned by this swarm using optional process-wide source accounting.
    source_connections: SourceConnections,
    /// Established-connection share of the peers without privilege, one slot per connection.
    public_share: PublicConnectionShare,
    /// The interval to perform maintenance.
    heartbeat: tokio::time::Interval,
    /// A single timer shared by all configured hub reconnects, dropped with the swarm.
    trusted_retry: Option<tokio::time::Interval>,
    /// Persistent reconnect state, bounded by the operator's configured hubs.
    trusted_dials: HashMap<BlsPublicKey, TrustedDial>,
    /// All peers for the manager.
    peers: AllPeers,
    /// The validated read-model of kad discovery: resolves a committee member's
    /// [`BlsPublicKey`] to its [`NetworkInfo`] on the hot send path. [`Self::auth_to_peer`] is
    /// a synchronous map probe on the swarm loop for every outbound BLS-addressed request;
    /// resolving through the kad store instead would cost a key hash, a db get, and a decode
    /// per call.
    ///
    /// The kad store is NOT a superset of this map: `get_record` query results are promoted
    /// straight into this cache (`close_kad_query` in consensus.rs) and are deliberately never
    /// written back to the store, so replacing this map with store reads would lose data.
    ///
    /// The lifecycles also differ. Store records lazily expire (the configured kad record TTL)
    /// and can be evicted (max-records cap, ban-triggered removal); entries here have NO TTL by
    /// design, because a committee member must stay resolvable for its whole committee window —
    /// an expiry-driven resolution failure would be a consensus liveness bug.
    ///
    /// Kad-sourced values are BLS signature verified and publisher-checked
    /// (`peer_record_valid` in consensus.rs), committee-gated per issue #827, malformed
    /// advertised RPC info stripped in [`Self::cache_known_peer`] — while the store holds raw
    /// signed record bytes.
    ///
    /// Bounded to pinned operator peers plus the tracked committee slots
    /// ([`Self::prune_known_peers`]); ordinary kad-sourced updates remain timestamp-monotonic,
    /// while clamped values allow bounded repair under the shared local freshness policy.
    known_peers: HashMap<BlsPublicKey, NetworkInfo>,
    /// Keys restored from the persisted kad store at startup, until the first
    /// [`Self::prune_known_peers`] settles them.
    ///
    /// A restored record is cached and bound like a discovered one before any committee is
    /// known, whatever class retained its row in the previous run. The first prune unbinds every
    /// restored key it drops whose peer has not been dialed or connected since, so a row only the
    /// tracked class held leaves no binding behind. Bounded by the persisted rows and emptied by
    /// that prune.
    restored_peers: HashSet<BlsPublicKey>,
    /// Admission metadata bounded to the same keys as the known-peer cache.
    known_timestamps: HashMap<BlsPublicKey, crate::freshness::RecordTimestamp>,
    /// Scheduled and eligible validator keys, with records retained for export only.
    ///
    /// Kept apart from `known_peers` on purpose: a record there creates a peer-id binding that
    /// decides request delivery and gossip attribution. A tracked record binds nothing and never
    /// reaches the peer store, scoring, pruning, or the admission inputs. A key that leaves every
    /// committee slot while still tracked moves its learned record here
    /// ([`Self::prune_known_peers`]); nothing moves the other way.
    tracked: TrackedKeys,
    /// BLS keys configured as bootstrap peers, labelled for the admission snapshot.
    ///
    /// Bounded by node configuration and never cleared.
    bootstrap_keys: HashSet<BlsPublicKey>,
    /// BLS keys configured as trusted hubs or trusted peers, labelled for the admission snapshot.
    ///
    /// Bounded by node configuration and never cleared.
    trusted_keys: HashSet<BlsPublicKey>,
    /// BLS keys whose `known_peers` entry is pinned and never evicted by committee rotation.
    ///
    /// Populated only by the operator-provisioned insertion paths — trusted/bootstrap/explicit
    /// peers — whose count is bounded by node configuration. Records restored from persistence
    /// at startup are NOT pinned: the persisted kad store holds peer-fillable third-party records
    /// (stored as the node's DHT storage duty), so restored entries stay subject to
    /// committee-rotation pruning. Every other `known_peers` entry is a kad-discovered committee
    /// record kept only while its key sits in a tracked committee slot, so
    /// [`Self::prune_known_peers`] can drop rotated-out members without touching
    /// operator-provisioned peers.
    pinned_peers: HashSet<BlsPublicKey>,
    /// BLS keys whose `known_peers` entry is a config-derived dial hint, not a network-learned
    /// advertisement record.
    ///
    /// Written by the operator-provisioned paths (trusted/bootstrap/explicit peers) and cleared
    /// the moment a signed record for the key reaches [`Self::cache_known_peer`] from kad
    /// discovery, a self-advertised push, or a restore from persistence. A stub says nothing
    /// about what the peer advertises (its rpc, its current multiaddrs), so the re-discovery
    /// triggers treat a stubbed committee member exactly like an unknown one — see
    /// [`Self::record_unlearned`]. Without this distinction a pinned stub would satisfy every
    /// "is the record known?" check, and a node that missed the peer's one-shot record push
    /// would never ask kad again. The same set scopes the timestamp-staleness exemption in
    /// [`Self::kad_timestamp_is_stale`]: only a stub's locally stamped timestamp is ignored, so a
    /// learned record under a pinned key still enjoys monotonicity against replayed older ones.
    ///
    /// Always a subset of `known_peers` (pruned alongside it). Today also a subset of
    /// `pinned_peers`, since every stub writer pins.
    stub_records: HashSet<BlsPublicKey>,
    /// Operator-owned launch bindings and addresses, fixed for this swarm's lifetime.
    ///
    /// Membership is chain-derived. Signed records can refresh RPC endpoints, but changing a
    /// launch identity or address requires a coordinated inventory update and restart.
    committee_peers: BTreeMap<BlsPublicKey, tn_types::P2pNode>,
    /// Addresses of the latest signed record cached for a `committee_peers` key, as signed,
    /// before the launch address replaced them in `known_peers`.
    ///
    /// Read only by the admission snapshot, which reports both address lists. Keys are a subset
    /// of `committee_peers`, so the map is bounded by the launch inventory. A config stub for the
    /// key also passes through the replacement, so an entry describes a signed record only while
    /// the key is not in `stub_records`.
    launch_record_addrs: HashMap<BlsPublicKey, Vec<Multiaddr>>,
    /// A queue of events that the `PeerManager` is waiting to produce.
    events: VecDeque<PeerEvent>,
    /// A queue of peers to dial.
    dial_requests: VecDeque<DialRequest>,
    /// Tracks temporarily banned peers to prevent immediate reconnection attempts.
    ///
    /// This LRU cache manages a time-based ban list that operates independently
    /// from the peer's state. Characteristics:
    ///
    /// - Prevents reconnection attempts at the network layer without affecting the peer's stored
    ///   state
    /// - Peers appear to be banned for connection purposes while still having a non-banned state
    ///   in the database
    /// - Ban records persist even after a peer is removed from the database, allowing rejection of
    ///   unknown peers based on previous temporary bans
    /// - Control the time-based LRU cache mechanism by leveraging the PeerManager's heartbeat
    ///   cycle for maintenance instead of requiring separate polling
    /// - The actual ban duration has a resolution limited by the heartbeat interval, as cache
    ///   cleanup occurs during heartbeat events
    ///
    /// The implementation uses `FnvHashSet` instead of the default Rust hasher `SipHash`
    /// for improved performance for short keys.
    temporarily_banned: BannedPeerCache<PeerId>,
    /// Potential peers discovered through kad.
    ///
    /// These peers are not connected and reserved for dial attempts at heartbeat intervals if
    /// connections drop.
    discovery_peers: HashMap<PeerId, Vec<Multiaddr>>,
    /// Peers whose last dial failed, or whose last connection opened by this node closed within
    /// [`FRESH_CONNECTION_WINDOW`], held for [`DIAL_FAILURE_BACKOFF`] or until they connect:
    /// discovery does not offer them and a dial to them that the peer manager did not request is
    /// refused before it sends anything, unless [`Self::exempt_from_dial_backoff`] (#1910).
    dial_backoff: BannedPeerCache<PeerId>,
    /// When the first open connection this node dialed to each peer was established, for
    /// [`FRESH_CONNECTION_WINDOW`]. An entry lives while the peer is connected, so the map is
    /// bounded by the connection limits.
    outbound_established: HashMap<PeerId, Instant>,
    /// Whether this node's own BLS key sits in the current committee slot.
    ///
    /// Recomputed from the local BLS key on every committee update. A member expects every other
    /// member; a non-member exports an expected committee peer count of 0.
    local_in_current_committee: bool,
    /// Per-source inbound kad `PutRecord` rate windows.
    ///
    /// Bounds the expensive BLS verify plus kad store write in `process_kad_put_request` to
    /// [`MAX_PUT_RECORDS_PER_WINDOW`] per [`PUT_RECORD_RATE_WINDOW`] per source, independent of
    /// ban state, so a valid but unbanned self-signed record flood cannot starve the network
    /// task that also relays consensus gossip (GHSA-f6rq-62rr-4h9g). Entries survive
    /// disconnects, expire on heartbeat, and never exceed [`MAX_RATE_WINDOWS`].
    put_record_windows: HashMap<PeerId, PutRecordWindow>,
    /// Inbound kad `PutRecord` verify budget that all untrusted sources share.
    ///
    /// The per-source windows alone let [`MAX_RATE_WINDOWS`] sources together reach 512
    /// verifies per second, and 61,440 at one aligned window boundary. This budget limits
    /// untrusted sources together to [`PUT_RECORD_BUDGET_REFILL_PER_SEC`] per second and
    /// [`PUT_RECORD_BUDGET_BURST`] at one instant. Validator, operator, and bootstrap sources
    /// are exempt, so committee record traffic never waits on it.
    put_record_budget: PutRecordBudget,
    /// Per-provider sliding windows bounding the inbound `AddProvider` write rate.
    ///
    /// `process_kad_add_provider` (consensus.rs) does a row read, BCS decode,
    /// merge, re-encode, insert, and a physical MDBX commit per inbound message
    /// on the network task, and repeating `AddProvider` for a key the peer
    /// already provides skips the store's capacity gate, so one unbanned peer
    /// could otherwise drive that work at line rate and starve the task that
    /// also relays consensus gossip. The key is the authenticated provider id
    /// (libp2p-kad proves `provider == source`). Entries survive disconnects,
    /// expire on heartbeat, and never exceed [`MAX_RATE_WINDOWS`]. Companion to the
    /// store-side eviction throttle in `KadStore::add_provider`. See issue #1001.
    add_provider_windows: HashMap<PeerId, AddProviderWindow>,
    /// When each peer was last charged for a request it sent while unidentified.
    ///
    /// Spaces the charges by [`UNIDENTIFIED_CHARGE_INTERVAL`]. Entries survive disconnects, so a
    /// reconnect does not change what the next request costs.
    unidentified_charges: LruCache<PeerId, Instant>,
    /// Prometheus metrics for peer lifecycle events.
    pub(super) metrics: PeerManagerMetrics,
}

impl PeerManager {
    /// Configure admission and bind this swarm's authenticated local identity.
    pub(crate) fn configure_admission(&mut self, config: AdmissionConfig, local: BlsPublicKey) {
        self.local_bls_key = Some(local);
        self.admission_policy.configure(config);
    }

    /// Query cached window records older than `max_age` again on each accepted window update.
    pub(crate) fn configure_record_max_age(&mut self, max_age: Duration) {
        self.record_max_age = Some(max_age);
    }

    /// Return admission observations separately from connected counts and consensus readiness.
    pub(crate) fn admission_status(&self) -> AdmissionStatus {
        self.evaluate_admission().0
    }

    /// Resolve the bounded committee and operator maps using this swarm's network identities.
    fn evaluate_admission(&self) -> (AdmissionStatus, HashSet<PeerId>) {
        self.admission_policy.evaluate(
            &self.known_peers,
            &self.stub_records,
            &self.admission_operator_peers,
            self.local_bls_key,
            self.local_peer_id,
            |peer| self.is_connected(peer),
        )
    }

    /// Build this swarm's admission snapshot from a single admission evaluation.
    ///
    /// Lists every key in a committee slot, the scheduled or eligible set, or the trusted or
    /// bootstrap configuration, except this swarm's own identity, sorted by key bytes. Committee
    /// slots come from the accepted window, or from the swarm's committee slots before a window
    /// is accepted. Each key reports the record or binding that [`Self::snapshot_record`]
    /// selects. `admitted` restates the admission predicate: the key is in the accepted window
    /// or holds an operator grant, and the identity admission resolves for it is authorized.
    /// A key held only as scheduled or eligible is neither, so a forged record claiming an
    /// authorized peer id for it is still not admitted.
    pub(crate) fn admission_snapshot(&self) -> SwarmAdmissionSnapshot {
        let (status, authorized) = self.evaluate_admission();
        let accepted = self.admission_policy.window();
        let window = accepted.unwrap_or_else(|| self.peers.committee_slots());
        // the chain order is the slot order of every entry, and the map sorts keys by bytes
        let slots = [TrackedSlot::Previous, TrackedSlot::Current, TrackedSlot::Next]
            .into_iter()
            .zip(window)
            .chain([
                (TrackedSlot::Scheduled, self.tracked.scheduled()),
                (TrackedSlot::Eligible, self.tracked.eligible()),
                (TrackedSlot::Trusted, &self.trusted_keys),
                (TrackedSlot::Bootstrap, &self.bootstrap_keys),
            ])
            .flat_map(|(slot, keys)| keys.iter().map(move |key| (*key, slot)))
            .filter(|(key, _)| Some(*key) != self.local_bls_key)
            .fold(BTreeMap::<BlsPublicKey, Vec<TrackedSlot>>::new(), |mut slots, (key, slot)| {
                slots.entry(key).or_default().push(slot);
                slots
            });
        let entries = slots
            .into_iter()
            .map(|(bls_key, slots)| {
                let (info, source, signed) = self.snapshot_record(&bls_key, window);
                let peer_id = info.map(|info| PeerId::from(info.pubkey.clone()));
                let multiaddrs = info.map(|info| info.multiaddrs.clone()).unwrap_or_default();
                let record_multiaddrs = self
                    .launch_record_addrs
                    .get(&bls_key)
                    .filter(|record| {
                        source == EntrySource::Stub && signed && **record != multiaddrs
                    })
                    .cloned();
                let granted = accepted.is_some_and(|committees| {
                    committees.iter().any(|keys| keys.contains(&bls_key))
                }) || self.admission_operator_peers.contains_key(&bls_key);
                // admission resolves a granted key through its `known_peers` entry, then its
                // operator binding, never through a tracked record
                let identity = self
                    .known_peers
                    .get(&bls_key)
                    .map(|info| PeerId::from(info.pubkey.clone()))
                    .or_else(|| self.admission_operator_peers.get(&bls_key).copied());
                TrackedEntry {
                    bls_pubkey: bls_key,
                    slots,
                    peer_id,
                    network_pubkey: info.map(|info| info.pubkey.clone()),
                    multiaddrs,
                    record_multiaddrs,
                    record_timestamp: info.filter(|_| signed).map(|info| info.timestamp),
                    source,
                    admitted: granted && identity.is_some_and(|peer| authorized.contains(&peer)),
                }
            })
            .collect();
        SwarmAdmissionSnapshot {
            network: self.metrics.network().to_owned(),
            tracked_epoch: self.tracked.epoch(),
            status,
            entries,
        }
    }

    /// Select the record or binding the admission snapshot reports for `bls_key`.
    ///
    /// A key in a committee slot of `window`, a committee member, or a pinned key (trusted,
    /// bootstrap, explicit, and launch peers all pin) reads `known_peers`, the cache admission
    /// itself resolves from: a `committee_peers` key is a launch stub, another config stub is a
    /// configured binding, and any other entry a signed record. Every other key, and such a key
    /// with no `known_peers` entry, reads its tracked record: a key that has just moved from the
    /// eligible set into a slot keeps that record until its committee lookup lands. A key with
    /// neither is unresolved. Returns the entry, its source, and whether the entry is a signed
    /// record rather than a configured binding.
    fn snapshot_record(
        &self,
        bls_key: &BlsPublicKey,
        window: [&HashSet<BlsPublicKey>; 3],
    ) -> (Option<&NetworkInfo>, EntrySource, bool) {
        let cached = window.iter().any(|keys| keys.contains(bls_key))
            || self.peers.is_committee_member(bls_key)
            || self.pinned_peers.contains(bls_key);
        let stub = self.stub_records.contains(bls_key);
        match self.known_peers.get(bls_key).filter(|_| cached) {
            Some(info) if self.committee_peers.contains_key(bls_key) => {
                (Some(info), EntrySource::Stub, !stub)
            }
            Some(info) if stub => (Some(info), EntrySource::Config, false),
            Some(info) => (Some(info), EntrySource::Record, true),
            None => match self.tracked.record(bls_key) {
                Some(info) => (Some(info), EntrySource::Record, true),
                None => (None, EntrySource::Unresolved, false),
            },
        }
    }

    /// Apply one predicate to every connection direction, including unknown pending identities.
    /// Closed rejects an unknown pending identity; authenticated establishment always rechecks.
    /// Each Closed denial is counted by `direction`.
    pub(super) fn check_admission(
        &self,
        peer: Option<&PeerId>,
        direction: crate::metrics::ConnectionDirection,
    ) -> Result<(), libp2p::swarm::ConnectionDenied> {
        let (status, authorized) = self.evaluate_admission();
        if status.effective() != AdmissionMode::Closed
            || peer.is_some_and(|id| authorized.contains(id))
        {
            Ok(())
        } else {
            self.metrics.record_closed_admission_denied(direction);
            Err(libp2p::swarm::ConnectionDenied::new(
                super::behavior::PeerAdmissionDenied::ClosedAdmission,
            ))
        }
    }

    /// A verified Closed grant bypasses discovery targets, never finite transport budgets.
    pub(super) fn admission_is_privileged(&self, peer: &PeerId) -> bool {
        let (status, authorized) = self.evaluate_admission();
        status.effective() == AdmissionMode::Closed && authorized.contains(peer)
    }

    /// Under effective Closed, return the authorized set that bounds discovery dials.
    /// Return `None` when the effective mode admits any peer. Evaluate once per pass.
    fn admission_dial_scope(&self) -> Option<HashSet<PeerId>> {
        let (status, authorized) = self.evaluate_admission();
        (status.effective() == AdmissionMode::Closed).then_some(authorized)
    }

    /// Unversioned compatibility updates must not enable a Closed policy.
    pub(crate) fn invalidate_admission(&mut self) {
        self.admission_policy.invalidate();
    }

    /// Atomically update authoritative membership and admission at an epoch revision.
    /// Old and contradictory updates fall back without replacing the accepted membership.
    /// An accepted epoch-start update always applies the committee update, as the unversioned
    /// update did, so a same-epoch re-entry keeps its side effects. An accepted renewal applies
    /// it only when membership changed. Return `true` when the committee update was applied.
    pub(crate) fn update_committees_at(
        &mut self,
        update: super::CommitteeUpdate,
        epoch: u64,
        previous: HashSet<BlsPublicKey>,
        current: HashSet<BlsPublicKey>,
        next: HashSet<BlsPublicKey>,
    ) -> bool {
        let status = self.admission_status();
        let membership_changed = status.epoch() != Some(epoch)
            || status.fallback() == Some(super::AdmissionFallback::Missing);
        let apply = match update {
            super::CommitteeUpdate::EpochStart => true,
            super::CommitteeUpdate::Renewal => membership_changed,
        };
        let accepted =
            self.admission_policy.update(epoch, previous.clone(), current.clone(), next.clone());
        if accepted {
            if status.configured() != AdmissionMode::Open {
                // Retry the complete window on every accepted update, renewals included. Cold
                // starts also need retiring identities before Closed can protect boundary traffic.
                // Outdated cached records are queried again, so a rotated network key is learned
                // from an authorized peer.
                let window = previous
                    .iter()
                    .chain(&current)
                    .chain(&next)
                    .filter(|key| Some(**key) != self.local_bls_key)
                    .copied()
                    .collect();
                self.trigger_window_lookups(&window);
            }
            if apply {
                self.update_committees(previous, current, next);
            }
        }
        self.reconcile_admission();
        accepted && apply
    }

    /// Revoke live connections outside a recovered Closed window without reputation penalties.
    fn reconcile_admission(&mut self) {
        let (status, authorized) = self.evaluate_admission();
        self.metrics.set_admission(&status);
        if status.effective() == AdmissionMode::Closed {
            let revoked: Vec<_> =
                self.peers.connected_peer_ids().filter(|peer| !authorized.contains(peer)).collect();
            revoked.into_iter().for_each(|peer| {
                // Revocation is local policy, not misbehavior. It never marks the disconnect as
                // banned, even when the peer shares an IP that was banned after it connected.
                // A reputation-banned peer is already disconnecting and is not listed here.
                let action = self.peers.update_connection_status(
                    &peer,
                    NewConnectionStatus::Disconnecting { banned: false },
                );
                self.events.push_back(PeerEvent::DisconnectPeer(peer));
                // Ordinary disconnect actions impose a temporary ban. Admission revocation
                // preserves existing ban ownership and creates no new ban or PX penalty.
                match action {
                    PeerAction::Ban(_) | PeerAction::Unban(_) => {
                        self.apply_peer_action(peer, action)
                    }
                    PeerAction::NoAction
                    | PeerAction::Disconnect
                    | PeerAction::DisconnectWithPX => {}
                }
            });
        }
    }

    /// Install a shared budget before any swarm is polled.
    pub(crate) fn set_source_budget(&mut self, budget: Option<SourceAdmissionBudget>) {
        self.source_connections.set_budget(budget);
    }

    /// Forward swarm lifecycle events to the connection lease owner.
    pub(crate) fn on_source_swarm_event(&mut self, event: &libp2p::swarm::FromSwarm<'_>) {
        self.source_connections.on_swarm_event(event);
    }

    /// Install the public connection share that matches the swarm's established-connection
    /// bounds.
    ///
    /// `ConsensusNetwork::new` calls this once at startup, ahead of the first poll of the swarm,
    /// so no slot is held yet and replacing the whole share (with empty maps) is correct.
    pub(crate) fn configure_public_share(&mut self, share: PublicConnectionShare) {
        self.public_share = share;
    }

    /// Whether a peer is exempt from the distinct-peer gate and from the public connection share.
    ///
    /// Privileged peers are the important peers (members of the previous, current and next
    /// committees, and trusted operator peers) and the peers that an effective Closed admission
    /// policy authorizes. Under Open admission, privilege is the committee plus the trusted
    /// operator peers. Bootstrap peers hold no share privilege: they are dial targets of this
    /// node, and the heartbeat prune frees public slots above the peer target.
    pub(super) fn peer_is_privileged(&self, peer: &PeerId) -> bool {
        self.peer_is_important(peer) || self.admission_is_privileged(peer)
    }

    /// Take a public share slot when a peer without privilege completes an established
    /// connection.
    ///
    /// A privileged peer (see [`Self::peer_is_privileged`]) takes no slot and is never refused
    /// here. A refusal logs at debug level and carries `PeerAdmissionDenied::PublicShare`, so an
    /// inbound refusal reaches the inbound denial metrics under its reason. The slot is freed by
    /// [`Self::release_public_connection`].
    pub(crate) fn reserve_public_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
    ) -> Result<(), libp2p::swarm::ConnectionDenied> {
        if self.peer_is_privileged(&peer) {
            Ok(())
        } else {
            self.public_share.reserve(connection_id, peer).map_err(|exceeded| {
                debug!(
                    target: "peer-manager",
                    ?peer,
                    held = self.public_share.held(),
                    held_by_peer = self.public_share.held_by(&peer),
                    %exceeded,
                    "public connection share refused connection"
                );
                libp2p::swarm::ConnectionDenied::new(
                    super::behavior::PeerAdmissionDenied::PublicShare(exceeded),
                )
            })
        }
    }

    /// Free the public share slot of one connection; an id without a slot frees nothing.
    pub(crate) fn release_public_connection(&mut self, connection_id: ConnectionId) {
        self.public_share.release(connection_id);
    }

    /// Reserve source occupancy at the authenticated established-connection boundary.
    ///
    /// Every denial is counted and logged. The importance signal is computed here so that
    /// a later protected-capacity policy can use it; today important peers are only
    /// logged at a higher level.
    pub(crate) fn reserve_source(
        &mut self,
        connection: ConnectionId,
        peer: PeerId,
        address: &Multiaddr,
        direction: crate::metrics::ConnectionDirection,
    ) -> Result<(), libp2p::swarm::ConnectionDenied> {
        let important = self.peer_is_important(&peer);
        self.source_connections.reserve(connection, peer, address).map_err(|error| {
            self.metrics.record_source_admission_denied(direction, error);
            if matches!(error, AdmissionError::Poisoned) {
                bounded_error!(PeerAdmission, target: "peer-manager", %error, "source admission accounting poisoned");
            } else if important {
                bounded_warn!(PeerAdmission, target: "peer-manager", ?peer, direction = direction.label(), %error, "source budget refused important peer");
            } else {
                debug!(target: "peer-manager", ?peer, direction = direction.label(), %error, "source budget refused connection");
            }
            libp2p::swarm::ConnectionDenied::new(error)
        })
    }

    /// Create a new instance of Self.
    pub(crate) fn new(
        local_peer_id: PeerId,
        config: &PeerConfig,
        metrics: PeerManagerMetrics,
    ) -> Self {
        let heartbeat =
            tokio::time::interval(tokio::time::Duration::from_secs(config.heartbeat_interval));

        let peers = AllPeers::new(
            config.dial_timeout,
            config.max_banned_peers,
            config.max_disconnected_peers,
            Arc::new(config.score_config),
        );
        let temporarily_banned = BannedPeerCache::new(
            config.excess_peers_reconnection_timeout,
            config.max_temporarily_banned_peers,
        );

        Self {
            local_peer_id,
            local_bls_key: None,
            admission_policy: Default::default(),
            record_max_age: None,
            admission_operator_peers: Default::default(),
            config: *config,
            source_connections: SourceConnections::default(),
            public_share: PublicConnectionShare::of(
                crate::consensus::MAX_ESTABLISHED_CONNECTIONS,
                crate::consensus::MAX_ESTABLISHED_CONNECTIONS_PER_PEER,
            ),
            heartbeat,
            trusted_retry: None,
            trusted_dials: HashMap::new(),
            peers,
            known_peers: Default::default(),
            restored_peers: Default::default(),
            known_timestamps: Default::default(),
            tracked: Default::default(),
            bootstrap_keys: Default::default(),
            trusted_keys: Default::default(),
            pinned_peers: Default::default(),
            stub_records: Default::default(),
            committee_peers: Default::default(),
            launch_record_addrs: Default::default(),
            events: Default::default(),
            dial_requests: Default::default(),
            temporarily_banned,
            discovery_peers: Default::default(),
            dial_backoff: BannedPeerCache::new(DIAL_FAILURE_BACKOFF, MAX_DIAL_BACKOFF_PEERS),
            outbound_established: Default::default(),
            local_in_current_committee: false,
            put_record_windows: Default::default(),
            put_record_budget: PutRecordBudget::new(Instant::now()),
            add_provider_windows: Default::default(),
            unidentified_charges: LruCache::new(MAX_UNIDENTIFIED_CHARGES),
            metrics,
        }
    }

    /// Install configured hubs once and start process-lifetime reconnect scheduling.
    ///
    /// Repeated installation cannot create duplicate dials or forgive an existing ban.
    /// Seeded launch bindings remain authoritative for identities and dial addresses.
    /// Hubs start at the configured default score, like ordinary peers, rather than the maximum:
    /// operator trust protects retention and exempts load penalties, but protocol faults still
    /// need to reach the normal disconnect and ban thresholds.
    pub(crate) fn add_trusted_peers(
        &mut self,
        peers: std::collections::BTreeMap<BlsPublicKey, P2pNode>,
    ) {
        let lookup_initial = self.heartbeat.period();
        let launch_peers = &self.committee_peers;
        peers.into_iter().filter(|(bls, endpoint)| {
            let compatible = launch_peers.iter().all(|(key, peer)| {
                (*key != *bls || peer.network_key == endpoint.network_key)
                    && (peer.network_key != endpoint.network_key || *key == *bls)
            });
            if !compatible {
                bounded_warn!(PeerState, target: "peer-manager", ?bls, "ignoring trusted hub that contradicts launch inventory");
            }
            compatible
        }).for_each(|(bls, endpoint)| {
            self.trusted_keys.insert(bls);
            self.trusted_dials.entry(bls).or_insert_with(|| {
                let info = NetworkInfo {
                    pubkey: endpoint.network_key,
                    multiaddrs: vec![launch_peers
                        .get(&bls)
                        .map(|peer| peer.network_address.clone())
                        .unwrap_or(endpoint.network_address)],
                    timestamp: tn_types::now(),
                    rpc: endpoint.rpc,
                };
                let displaced = self.peers.retain_operator_peer(
                    bls,
                    info.pubkey.clone(),
                    info.multiaddrs.clone(),
                );
                self.events.extend(displaced.map(PeerEvent::DisconnectPeer));
                self.pinned_peers.insert(bls);
                // Configured hubs are operator grants under closed connection admission.
                self.admission_operator_peers.insert(bls, info.pubkey.clone().into());
                // Keep a restored or learned record that matches the configured binding, so a
                // committee hub still resolves its BLS identity. The config wins a conflict.
                let matches = self.known_peers.get(&bls).map(|known| known.pubkey == info.pubkey);
                if matches == Some(false) {
                    bounded_warn!(PeerState,
                        target: "peer-manager",
                        ?bls,
                        "known record conflicts with the trusted_nodes binding, using the configured binding"
                    );
                }
                if matches != Some(true) {
                    self.stub_records.insert(bls);
                    self.known_peers.insert(bls, info.clone());
                }
                let now = Instant::now();
                TrustedDial {
                    info,
                    next_attempt: now,
                    backoff: TRUSTED_RETRY_INITIAL,
                    lookup_next: now,
                    lookup_backoff: lookup_initial,
                }
            });
        });
        if !self.trusted_dials.is_empty() {
            self.trusted_retry.get_or_insert_with(|| {
                let mut timer = tokio::time::interval(TRUSTED_RETRY_INITIAL);
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                timer
            });
            self.retry_trusted_peers();
        }
    }

    /// Schedule due hub dials without depending on discovery or the population target.
    fn retry_trusted_peers(&mut self) {
        let now = Instant::now();
        let peers = &self.peers;
        let queued = &self.dial_requests;
        let local_id = self.local_peer_id;
        let dials: Vec<_> = self
            .trusted_dials
            .iter_mut()
            .filter_map(|(bls, dial)| {
                let id: PeerId = dial.info.pubkey.clone().into();
                let status = peers.get_peer(&id).map(|peer| peer.connection_status());
                if id == local_id
                    || status
                        .is_some_and(|status| matches!(status, ConnectionStatus::Connected { .. }))
                {
                    dial.backoff = TRUSTED_RETRY_INITIAL;
                    dial.next_attempt = now + TRUSTED_RETRY_INITIAL;
                    None
                } else if now >= dial.next_attempt
                    && !queued.iter().any(|request| request.peer_id == id)
                    && status.is_none_or(|status| {
                        matches!(
                            status,
                            ConnectionStatus::Disconnected { .. } | ConnectionStatus::Unknown
                        )
                    })
                {
                    dial.next_attempt = now + dial.backoff;
                    dial.backoff = dial.backoff.saturating_mul(2).min(TRUSTED_RETRY_MAX);
                    Some((*bls, id, dial.info.clone()))
                } else {
                    None
                }
            })
            .collect();
        dials.into_iter().for_each(|(bls, id, info)| {
            let displaced =
                self.peers.retain_operator_peer(bls, info.pubkey, info.multiaddrs.clone());
            self.events.extend(displaced.map(PeerEvent::DisconnectPeer));
            self.dial_peer(id, info.multiaddrs, None);
        });
    }

    /// Explicitly add a "trusted" peer and dial it.
    ///
    /// These peers retain connections under population pressure and bypass load scoring.
    /// Protocol and cryptographic violations remain eligible for penalties and bans.
    /// This does not unban ips and should only be called during initialization.
    pub(crate) fn add_trusted_peer_and_dial(
        &mut self,
        bls_key: BlsPublicKey,
        mut info: NetworkInfo,
        reply: oneshot::Sender<NetworkResult<()>>,
    ) {
        if !self.launch_binding_matches(bls_key, &info) {
            let _ = reply.send(Err(NetworkError::ProtocolError(format!(
                "trusted peer {bls_key} contradicts the launch inventory"
            ))));
        } else {
            self.committee_peers.get(&bls_key).iter().for_each(|peer| {
                info.multiaddrs = vec![peer.network_address.clone()];
            });
            self.add_matching_trusted_peer_and_dial(bls_key, info, reply);
        }
    }

    /// Install trust and dial only after checking the fixed launch binding.
    fn add_matching_trusted_peer_and_dial(
        &mut self,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
        reply: oneshot::Sender<NetworkResult<()>>,
    ) {
        let peer_id: PeerId = info.pubkey.clone().into();
        let multiaddr = info.multiaddrs.clone();
        self.admission_operator_peers.insert(bls_key, peer_id);
        self.trusted_keys.insert(bls_key);
        self.peers.add_trusted_peer(bls_key, info.pubkey.clone());

        // remove from temporary banned and warn if peer was banned
        if self.temporarily_banned.remove(&peer_id) {
            bounded_warn!(PeerState, target: "peer-manager", ?peer_id, "removed trusted peer from temporarily banned list");
        }
        // trusted peers are operator-provisioned; pin so committee rotation never evicts them.
        // the entry is a config stub until the peer's own signed record replaces it
        self.pinned_peers.insert(bls_key);
        self.stub_records.insert(bls_key);
        self.known_peers.insert(bls_key, info);

        self.dial_peer(peer_id, multiaddr, Some(reply));
    }

    /// Process the request to dial a peer.
    pub(crate) fn dial_peer(
        &mut self,
        peer_id: PeerId,
        multiaddrs: Vec<Multiaddr>,
        reply: Option<oneshot::Sender<NetworkResult<()>>>,
    ) {
        // never dial our own identity (e.g. a self entry that reached the
        // discovery/dial path via a learned hairpin address). Report success so
        // retrying callers (`dial_peer_bls`) treat it as a no-op, not a failure
        // to back off on.
        if self.is_local_peer(&peer_id) {
            debug!(target: "peer-manager", ?peer_id, "skipping dial request for local peer id");
            if let Some(reply) = reply {
                send_or_log_error!(reply, Ok(()), "DialPeer- Self", peer = peer_id);
            }
            return;
        }
        // return early if peer is banned, connected, or currently being dialed
        if let Some(peer) = self.peers.get_peer(&peer_id) {
            match peer.connection_status() {
                ConnectionStatus::Banned { .. } => {
                    Self::refuse_banned_dial(peer_id, reply, false);
                    return;
                }
                ConnectionStatus::Dialing { .. } => {
                    // report error - dialing already in progress
                    let error = NetworkError::AlreadyDialing(format!("Already dialing {peer_id}"));
                    debug!(target: "peer-manager", ?error, "invalid dial request");
                    if let Some(reply) = reply {
                        send_or_log_error!(
                            reply,
                            Err(error),
                            "DialPeer- Already dialing",
                            peer = peer_id
                        );
                    }
                    return;
                }
                ConnectionStatus::Connected { .. } => {
                    // report error - dialing already connected
                    let error =
                        NetworkError::AlreadyConnected(format!("Already connected {peer_id}"));
                    debug!(target: "peer-manager", ?error, "invalid dial request");
                    if let Some(reply) = reply {
                        send_or_log_error!(
                            reply,
                            Err(error),
                            "DialPeer- Already connected",
                            peer = peer_id
                        );
                    }
                    return;
                }
                _ => { /* ignore */ }
            }
        }
        // schedule swarm to dial peer
        debug!(target: "peer-manager", ?peer_id, "sending dial request to swarm");
        let request = DialRequest { peer_id, multiaddrs, reply };
        self.dial_requests.push_back(request);
    }

    /// Check if this peer is already registered as dialing.
    ///
    /// Self and kad behaviors can initiate dial attempts. This is used to filter pending outbound
    /// connections.
    pub(super) fn dial_attempt_already_registered(&self, peer_id: &PeerId) -> bool {
        self.peers.get_peer(peer_id).is_some_and(|peer| peer.connection_status().is_dialing())
    }

    /// Push a [PeerEvent].
    pub(super) fn push_event(&mut self, event: PeerEvent) {
        self.events.push_back(event);
    }

    /// Register a dial attempt to return the result to caller.
    ///
    /// This method initializes the peer and sets the connection to `Dialing`.
    /// If a dial attempt was already registered, the reply channel is updated.
    pub(super) fn register_dial_attempt(
        &mut self,
        peer_id: PeerId,
        reply: Option<oneshot::Sender<NetworkResult<()>>>,
    ) {
        self.peers.register_dial_attempt(peer_id, reply);
    }

    /// Report to the caller that a dial to a banned peer is refused.
    ///
    /// `queued` marks a request that was valid when it was queued and whose peer was banned
    /// while it waited. That is an ordinary race, not a caller error, so it is logged at debug.
    fn refuse_banned_dial(
        peer_id: PeerId,
        reply: Option<oneshot::Sender<NetworkResult<()>>>,
        queued: bool,
    ) {
        let error = NetworkError::DialBannedPeer(format!("Peer {peer_id} is banned"));
        if queued {
            debug!(target: "peer-manager", ?error, "refusing a queued dial to a peer banned while it waited");
        } else {
            bounded_warn!(PeerState, target: "peer-manager", ?error, "invalid dial request");
        }
        if let Some(reply) = reply {
            send_or_log_error!(reply, Err(error), "DialPeer- Peer Banned", peer = peer_id);
        }
    }

    /// Return the next dial request if it exists.
    ///
    /// A request whose peer was banned while it waited in the queue is refused here, as
    /// [`Self::dial_peer`] refuses one for a peer that is already banned. Dialing it would move
    /// the record from `Banned` to `Dialing`, which releases the ban's IP counts.
    pub(super) fn next_dial_request(&mut self) -> Option<DialRequest> {
        while let Some(request) = self.dial_requests.pop_front() {
            let banned = self
                .peers
                .get_peer(&request.peer_id)
                .is_some_and(|peer| peer.connection_status().is_banned());
            if !banned {
                return Some(request);
            }
            Self::refuse_banned_dial(request.peer_id, request.reply, true);
        }
        None
    }

    /// Notify the caller that a dial attempt was successful.
    pub(super) fn notify_dial_result(&mut self, peer_id: &PeerId, result: NetworkResult<()>) {
        self.peers.notify_dial_result(peer_id, result);
    }

    /// Poll events.
    ///
    /// This method is called when the peer manager is `poll`ed by the swarm.
    /// The next event is returned, unless there are no events to pass to the swarm.
    /// When events are empty, the capacity of the vector is shrunk as much as possible.
    pub(super) fn poll_events(&mut self) -> Option<PeerEvent> {
        if self.events.is_empty() {
            // expect ~32 events
            if self.events.capacity() > 64 {
                self.events.shrink_to(32);
            }
            None
        } else {
            self.events.pop_front()
        }
    }

    /// Poll retry timers and refresh unresolved configured identities on each heartbeat.
    ///
    /// Return whether regular peer maintenance is due.
    pub(super) fn heartbeat_ready(&mut self, cx: &mut Context<'_>) -> bool {
        if self.trusted_retry.as_mut().is_some_and(|timer| timer.poll_tick(cx).is_ready()) {
            self.retry_trusted_peers();
        }
        let ready = self.heartbeat.poll_tick(cx).is_ready();
        if ready {
            // Retry configured hubs whose record is still unresolved, inside each hub's lookup
            // backoff. Bootstrap entries are looked up only through committee discovery.
            self.trigger_trusted_lookups(None);
            self.trigger_tracked_lookups();
        }
        ready
    }

    /// Heartbeat maintenance.
    ///
    /// The manager runs routine maintenance to decay penalties for peers. This method
    /// is routine and can not further penalize peers.
    pub(super) fn heartbeat(&mut self) {
        self.reconcile_admission();
        // update peers
        let actions =
            self.peers.heartbeat_maintenance(self.config.excess_peers_reconnection_timeout);
        for (peer_id, action) in actions {
            self.apply_peer_action(peer_id, action);
        }

        // Emit peer metrics via tracing for OpenTelemetry export.
        let connected_count = self.peers.connected_peer_ids().count();
        let connected_or_dialing = self.connected_or_dialing_peers().len();
        let banned_count = self.temporarily_banned.len();
        tracing::info!(
            target: "tn::network",
            connected_count,
            connected_or_dialing,
            banned_count,
            "peer metrics heartbeat"
        );
        self.metrics.set_peer_counts(
            connected_count,
            self.known_peers.len(),
            self.discovery_peers.len(),
            banned_count,
        );
        self.record_committee_connectivity();
        self.record_tracked_resolution();

        // enforce connection limits
        self.prune_connected_peers();

        // update timestamps
        self.unban_temp_banned_peers();
        self.dial_backoff.heartbeat();
        self.metrics.set_dial_backoff_peers(self.dial_backoff.len());

        // Release expired rate budgets independently of connection lifetime.
        self.prune_rate_windows();

        // manage discovery peers
        self.discovery_heartbeat();
    }

    /// Remove fully lapsed inbound kad budgets so disconnected identities cannot accumulate.
    ///
    /// A sliding AddProvider window remains live until its newest admission expires. Pruning
    /// only on heartbeat bounds cleanup work even when untracked sources flood a full map.
    fn prune_rate_windows(&mut self) {
        let now = Instant::now();
        self.put_record_windows
            .retain(|_, window| now.duration_since(window.started) < PUT_RECORD_RATE_WINDOW);
        self.add_provider_windows.retain(|_, window| {
            window
                .admitted
                .back()
                .is_some_and(|admitted| now.duration_since(*admitted) < ADD_PROVIDER_RATE_WINDOW)
        });
    }

    /// Temporarily ban `peer_id` in the bounded reconnection-timeout cache.
    ///
    /// If admitting the peer pushes the cache past its size cap, the oldest entry is evicted and a
    /// [`PeerEvent::Unbanned`] is emitted for it, so dependent state (such as the gossipsub
    /// blacklist maintained via `Banned`/`Unbanned`) stays in sync with the removal. This mirrors
    /// the age-based eviction in [`Self::unban_temp_banned_peers`], which unbans each dropped peer.
    fn temporarily_ban(&mut self, peer_id: PeerId) {
        let (_is_new, evicted) = self.temporarily_banned.insert(peer_id);
        if let Some(evicted_peer) = evicted {
            self.push_event(PeerEvent::Unbanned(evicted_peer));
        }
    }

    /// Apply a [PeerAction].
    ///
    /// Actions on peers happen when their reputation or connection status changes.
    fn apply_peer_action(&mut self, peer_id: PeerId, action: PeerAction) {
        match action {
            PeerAction::Ban(ip_addrs) => {
                debug!(target: "peer-manager", ?peer_id, ?ip_addrs, "reputation update results in ban");
                self.temporarily_ban(peer_id);
                self.process_ban(&peer_id);
            }
            PeerAction::Disconnect => {
                debug!(target: "peer-manager", ?peer_id, "reputation update results in disconnect");
                self.temporarily_ban(peer_id);
                self.push_event(PeerEvent::DisconnectPeer(peer_id));
            }
            PeerAction::DisconnectWithPX => {
                debug!(target: "peer-manager", ?peer_id, "reputation update results in temp ban with PX");
                // prevent immediate reconnection attempts
                self.temporarily_ban(peer_id);
                let exchange = self.peers.peer_exchange();
                self.events.push_back(PeerEvent::DisconnectPeerX(peer_id, exchange));
            }
            PeerAction::Unban(ip_addrs) => {
                debug!(target: "peer-manager", ?peer_id, ?ip_addrs, "reputation update results in unban");
                self.push_event(PeerEvent::Unbanned(peer_id));
            }

            PeerAction::NoAction => { /* nothing to do */ }
        }
    }

    /// Returns a boolean indicating if a peer is already connected or disconnecting.
    ///
    /// Used when handling connection closed events from the swarm.
    pub(super) fn is_peer_connected_or_disconnecting(&self, peer_id: &PeerId) -> bool {
        self.peers.is_peer_connected_or_disconnecting(peer_id)
    }

    /// Returns boolean if the ip address is banned.
    pub(super) fn is_ip_banned(&self, ip: &IpAddr) -> bool {
        self.peers.ip_banned(ip)
    }

    /// Returns a boolean if the peer is a known validator.
    ///
    /// Membership spans the previous, current, and next committees tracked by `AllPeers`, so peers
    /// from the just-completed epoch and the upcoming epoch both count. (NVV support remains future
    /// work.) A configuration hint must first be confirmed by a verified signed node record.
    pub(crate) fn is_peer_validator(&self, peer_id: &PeerId) -> bool {
        self.peer_to_bls(peer_id).is_some() && self.peers.is_peer_validator(peer_id)
    }

    /// Returns a boolean if the peer is connected.
    pub(super) fn is_connected(&self, peer_id: &PeerId) -> bool {
        self.peers.get_peer(peer_id).is_some_and(|peer| {
            matches!(peer.connection_status(), ConnectionStatus::Connected { .. })
        })
    }

    /// Returns a boolean if the peer table has an entry for the peer.
    pub(super) fn is_tracked_peer(&self, peer_id: &PeerId) -> bool {
        self.peers.get_peer(peer_id).is_some()
    }

    /// Whether `peer_id` is this swarm's own identity.
    ///
    /// A self-connection (the node dialing its own peer id, e.g. via a learned
    /// hairpin address) is not a real peer: it must never be dialed, registered
    /// for discovery, accepted as a connection, or penalized.
    pub(super) fn is_local_peer(&self, peer_id: &PeerId) -> bool {
        &self.local_peer_id == peer_id
    }

    /// Check if the peer id is banned or associated with any banned ip addresses.
    ///
    /// This is called before accepting new connections. Also checks that the peer
    /// wasn't temporarily banned due to excess peers connections.
    pub(crate) fn peer_banned(&self, peer_id: &PeerId) -> bool {
        debug!(
            target: "peer-manager",
            ?peer_id,
            "checking if peer banned...current banned peers:\n{:?}",
            self.temporarily_banned
        );
        self.temporarily_banned.contains(peer_id) || self.peers.peer_banned(peer_id)
    }

    /// Process new connection and return boolean indicating if the peer limit was reached.
    pub(super) fn peer_limit_reached(&self, endpoint: &ConnectedPoint) -> bool {
        debug!(target: "peer-manager", connected_peers=?self.peers.connected_peer_ids().count(), "checking peer limits");
        if endpoint.is_dialer() {
            // this node dialed peer
            self.peers.connected_peer_ids().count() >= self.config.max_outbound_dialing_peers()
        } else {
            // peer dialed this node
            self.connected_or_dialing_peers().len() >= self.config.max_peers()
        }
    }

    /// Return an iterator of peers that are connected or dialed.
    pub(crate) fn connected_or_dialing_peers(&self) -> Vec<PeerId> {
        trace!(target: "peer-manager", "all peers:\n{:?}", self.peers);
        self.peers.connected_or_dialing_peers()
    }

    /// Return `true` if `bls_key` belongs to a member of the current committee.
    pub(crate) fn is_current_committee_member(&self, bls_key: &BlsPublicKey) -> bool {
        self.peers.current_committee().contains(bls_key)
    }

    /// Record an inbound `AddProvider` from `provider` and report whether it
    /// exceeds the per-provider window budget.
    ///
    /// Returns `true` when the message is over budget or an untracked provider cannot fit
    /// within [`MAX_RATE_WINDOWS`], so the caller should drop and penalize it. The local peer
    /// id is exempt. Admissions expire individually after [`ADD_PROVIDER_RATE_WINDOW`],
    /// and rejected messages neither extend the window nor allocate admission timestamps.
    pub(crate) fn add_provider_rate_limited(&mut self, provider: PeerId) -> bool {
        if self.is_local_peer(&provider) {
            false
        } else if self.add_provider_windows.len() >= MAX_RATE_WINDOWS
            && !self.add_provider_windows.contains_key(&provider)
        {
            true
        } else {
            let now = Instant::now();
            let window = self
                .add_provider_windows
                .entry(provider)
                .or_insert_with(|| AddProviderWindow { admitted: VecDeque::new() });
            window
                .admitted
                .retain(|admitted| now.duration_since(*admitted) < ADD_PROVIDER_RATE_WINDOW);
            if window.admitted.len() >= MAX_ADD_PROVIDERS_PER_WINDOW {
                true
            } else {
                window.admitted.push_back(now);
                false
            }
        }
    }

    /// Process a penalty from the application layer.
    ///
    /// The application layer reports issues from peers that are processed here.
    /// Some reports are propagated to libp2p network layer. Caller is responsible
    /// for specifying the severity of the penalty to apply.
    pub(crate) fn process_penalty(&mut self, peer_id: PeerId, penalty: Penalty) {
        // Never penalize our own identity. A self-connection (e.g. a learned
        // hairpin address routed back to our own peer id) must not feed the
        // score model and ban the node's own worker. Guard before recording the
        // metric so a self-event does not pollute penalty counts.
        if self.is_local_peer(&peer_id) {
            debug!(target: "peer-manager", ?peer_id, "skipping penalty for local peer id");
            return;
        }
        let outcome = self.peers.penalty_outcome(&peer_id, penalty);
        let action = self.peers.process_penalty(&peer_id, penalty);
        self.metrics.record_penalty(&penalty, outcome);

        debug!(target: "peer-manager", ?peer_id, ?action, "processed penalty");
        self.apply_peer_action(peer_id, action);
    }

    /// Charge `peer_id` for a request it sent while this node holds no BLS key for it.
    ///
    /// The request cannot be served, because the application needs the requester's key. Such
    /// requests are an honest race at first: a peer can send before this node has fetched its
    /// signed record. The charge is therefore [`Penalty::Mild`] and falls at most once per
    /// [`UNIDENTIFIED_CHARGE_INTERVAL`], however many requests arrive. Only a peer that keeps
    /// sending and stays unidentified is disconnected.
    ///
    /// A peer that configuration names (a committee, bootstrap or trusted peer) is not charged.
    /// Its key is known and only the signed record that confirms it is still to come, which
    /// every node goes through each time it starts.
    ///
    /// A committee member that configuration does not name cannot be told from any other peer
    /// until its record arrives, so it is charged like one.
    pub(crate) fn penalize_unidentified_request(&mut self, peer_id: PeerId) {
        let now = Instant::now();
        let charged_recently = self
            .unidentified_charges
            .get(&peer_id)
            .is_some_and(|last| now.duration_since(*last) < UNIDENTIFIED_CHARGE_INTERVAL);
        if !charged_recently && self.peers.bls_for_peer(&peer_id).is_none() {
            self.unidentified_charges.put(peer_id, now);
            self.process_penalty(peer_id, Penalty::Mild);
        }
    }

    /// Process newly banned IP addresses.
    ///
    /// The peer is disconnected and is banned from network layer.
    fn process_ban(&mut self, peer_id: &PeerId) {
        self.metrics.record_peer_banned();
        // ensure unbanned events are removed for this peer
        self.events.retain(|event| {
            if let PeerEvent::Unbanned(unbanned_peer_id) = event {
                unbanned_peer_id != peer_id
            } else {
                true
            }
        });

        // push banned event
        self.events.push_back(PeerEvent::Banned(*peer_id));
    }

    /// Disconnect from a peer.
    ///
    /// This is the recommended graceful disconnect method and is called when peers
    /// are penalized or if connecting with a dialing peer would result in excess peer
    /// count.
    ///
    /// The argument `support_discovery` indicates if the disconnect message should
    /// include additional connected peers to help the peer discovery other nodes.
    /// Peers that are disconnected because of excess peer limits support discovery.
    pub(crate) fn disconnect_peer(&mut self, peer_id: PeerId, support_discovery: bool) {
        let action = self.peers.update_connection_status(
            &peer_id,
            NewConnectionStatus::Disconnecting { banned: false },
        );

        debug!(target: "peer-manager", ?action, "disconnect peer results in:");

        // include peer exchange or not
        if !support_discovery {
            self.events.push_back(PeerEvent::DisconnectPeer(peer_id));
        } else if !matches!(action, PeerAction::DisconnectWithPX) {
            // `DisconnectWithPX` (a connected or dialing peer) emits `DisconnectPeerX` itself
            let exchange = self.peers.peer_exchange();
            self.events.push_back(PeerEvent::DisconnectPeerX(peer_id, exchange));
        }

        self.apply_peer_action(peer_id, action);
    }

    /// Register a connected peer if their reputation is sufficient.
    ///
    /// Returns a boolean if the peer was successfully registered. This is the initial
    /// method to call for registering a new peer through dialing or incoming connections.
    pub(super) fn register_peer_connection(
        &mut self,
        peer_id: &PeerId,
        connection: ConnectionType,
    ) -> bool {
        if self.peers.peer_banned(peer_id) {
            // log error if the peer is banned
            bounded_error!(PeerState, target: "peer-manager", ?peer_id, "connected with banned peer");
            return false;
        }

        match connection {
            ConnectionType::IncomingConnection { multiaddr } => {
                self.peers.update_connection_status(
                    peer_id,
                    NewConnectionStatus::Connected {
                        multiaddr,
                        direction: ConnectionDirection::Incoming,
                    },
                );
            }
            ConnectionType::OutgoingConnection { multiaddr } => {
                self.peers.update_connection_status(
                    peer_id,
                    NewConnectionStatus::Connected {
                        multiaddr,
                        direction: ConnectionDirection::Outgoing,
                    },
                );
                // this node dials for outgoing connections
                self.notify_dial_result(peer_id, Ok(()));
            }
        }

        self.trusted_dials
            .values_mut()
            .filter(|dial| PeerId::from(dial.info.pubkey.clone()) == *peer_id)
            .for_each(|dial| {
                dial.backoff = TRUSTED_RETRY_INITIAL;
                dial.next_attempt = Instant::now() + TRUSTED_RETRY_INITIAL;
            });
        // A replacement connection can resolve a hub whose initial record push was interrupted.
        // Only this peer's own key is queried, and only when it is a configured hub with an
        // unresolved record and an elapsed lookup backoff.
        self.trigger_trusted_lookups(Some(peer_id));
        true
    }

    /// Register disconnected peers.
    ///
    /// Some peers are disconnected with the intention to ban that peer.
    /// This method registers the peer as disconnected and ensures the list of banned/disconnected
    /// peers doesn't grow infinitely large. Peers may become "unbanned" if the limit for banned
    /// peers is reached. Inbound kad budgets survive disconnects until they expire, preventing
    /// reconnection from restoring a peer's allowance.
    pub(super) fn register_disconnected(&mut self, peer_id: &PeerId) {
        let (action, pruned_peers) = self.peers.register_disconnected(peer_id);

        debug!(target: "peer-manager", ?action, ?pruned_peers, ?peer_id, "register disconnected");

        // banning is the only action that happens after disconnect
        // if the peer is banned then manager needs to apply the ban still
        // otherwise, there is no other action to take
        if action.is_ban() {
            debug!(target: "peer-manager", ?peer_id, "processing ban");
            self.apply_peer_action(*peer_id, action);
        }

        // process pruned peers
        self.events
            .extend(pruned_peers.into_iter().map(|(peer_id, _)| PeerEvent::Unbanned(peer_id)));
    }

    /// Prune peers to reach target peer counts.
    ///
    /// Trusted peers and validators are ignored. Peers are sorted from lowest to highest score and
    /// removed until excess peer count reaches target. Among peers with the same score and
    /// routability the youngest connection is pruned first, so a stable long-lived public peer
    /// outlives churn from fresh connections (issue #1893).
    ///
    /// Peers this node dialed are not pruned while there are `target_outbound_peers` or fewer of
    /// them, so peers that dial in cannot push out the peers this node dialed (issue #1939). The
    /// node stays above its target if only those peers are left to prune.
    ///
    /// The floor looks at direction and score, not at who the peer is. Under Open admission (the
    /// default), a dial Kademlia opens for its own queries counts, and a query's targets come from
    /// other peers' answers, so a remote peer can place peers of its choosing in the floor's free
    /// slots. A peer inside the floor is also kept over a higher-scoring peer that dialed in, as
    /// long as its score stays above the disconnect threshold; a peer at or below it has no place
    /// in the floor. Exempt peers are never affected.
    fn prune_connected_peers(&mut self) {
        // connected peers sorted from lowest to highest aggregate score
        // peers that do not participate in the kad routing table are prioritized for disconnect
        let connected_peers = self.peers.connected_peers_by_score_and_routability();
        let mut excess_peer_count =
            connected_peers.len().saturating_sub(self.config.target_num_peers);
        if excess_peer_count == 0 {
            // no excess peers
            return;
        }

        // every outbound peer above the disconnect threshold counts toward the floor, including
        // exempt ones, which always stay
        let outbound_floor = self.config.target_outbound_peers();
        let mut outbound_count =
            connected_peers.iter().filter(|(_, peer)| peer.holds_outbound_floor()).count();

        // Retention protection does not exempt any peer from protocol bans or resource budgets.
        let ready_to_prune = connected_peers
            .iter()
            .filter(|(peer_id, _)| !self.admission_is_privileged(peer_id))
            .filter(|(peer_id, _)| !self.peer_policy(peer_id).protects_retention())
            .map(|(peer_id, peer)| (*peer_id, peer.holds_outbound_floor()))
            .collect::<Vec<_>>();

        // disconnect peers until excess_peer_count is 0 or no more peers
        for (peer_id, outbound) in ready_to_prune {
            if excess_peer_count == 0 {
                break;
            }
            if outbound {
                if outbound_count <= outbound_floor {
                    continue;
                }
                outbound_count = outbound_count.saturating_sub(1);
            }
            self.disconnect_peer(peer_id, true);
            excess_peer_count = excess_peer_count.saturating_sub(1);
        }
    }

    /// Unban temporarily banned peers.
    ///
    /// Peers are temporarily "banned" when trying to connect while this node has excess peers.
    fn unban_temp_banned_peers(&mut self) {
        for peer_id in self.temporarily_banned.heartbeat() {
            self.push_event(PeerEvent::Unbanned(peer_id));
        }
    }

    /// Process peer exchange for peer discovery.
    ///
    /// This method is called when a peer disconnects immediately from this node due to having too
    /// many peers. The disconnecting peer shares information about other known peers to
    /// facilitate discovery.
    ///
    /// Peers should be wary of these reported peers (eclipse attacks). Peers discovered through
    /// kademlia are prioritized over peer exchange by only processing up to the missing target
    /// number of discovery peers from exchange map.
    pub(crate) fn process_peer_exchange(&mut self, peers: PeerExchangeMap) {
        // check if discovery peers needed
        let max_discovery_peers = self.config.max_discovery_peers();
        let current_count = self.discovery_peers.len();

        // seed discovery peers from peer exchange
        if current_count < max_discovery_peers {
            // reservoir-sample the missing target number of eligible peers so the
            // collected buffer and the shuffle stay bounded by the open discovery
            // slots; the per-entry eligibility pass still visits each codec-bounded entry
            let peers_to_take = max_discovery_peers - current_count;
            let mut rng = rand::rng();
            let scope = self.admission_dial_scope();
            let peers = peers
                .into_iter()
                .filter_map(|(_, (net_key, addrs))| {
                    let info =
                        PeerInfo { peer_id: net_key.into(), addrs: addrs.into_iter().collect() };

                    // filter out ineligible peers
                    if self.eligible_for_discovery(&info, scope.as_ref()) {
                        debug!(target: "peer-manager", ?info, "peer exchange eligible");
                        Some(info)
                    } else {
                        debug!(target: "peer-manager", peer=?self.peers.get_peer(&info.peer_id), ?info, "peer exchange ineligible");
                        None
                    }
                })
                .choose_multiple(&mut rng, peers_to_take);

            debug!(target: "peer-manager", sampled=?peers, "processing peer exchange");

            // add sampled peers for discovery
            peers.into_iter().for_each(|peer| {
                debug!(target: "peer-manager", peer=?peer.peer_id, "added peer to discovery peers");
                self.discovery_peers.insert(peer.peer_id, peer.addrs);
            });
        }
    }

    /// Create [PeerExchangeMap] for exchange with peers.
    pub(crate) fn peers_for_exchange(&self) -> PeerExchangeMap {
        self.peers.peer_exchange()
    }

    /// Return the score for a peer if they exist.
    pub(crate) fn peer_score(&self, peer_id: &PeerId) -> Option<f64> {
        self.peers.get_peer(peer_id).map(|peer| peer.score().aggregate_score())
    }

    /// Derive independent privileges from live committee membership and operator configuration.
    ///
    /// Bootstrap and explicitly configured discovery peers gain admission eligibility alone.
    /// Operator allowlisting remains sticky; committee privileges expire with the last slot.
    pub(super) fn peer_policy(&self, peer_id: &PeerId) -> super::policy::PeerPolicy {
        let policy = self.peers.peer_policy(peer_id);
        self.peer_to_bls(peer_id)
            .filter(|key| self.pinned_peers.contains(key))
            .map_or(policy, |_| policy.grant(super::policy::TrustBasis::Bootstrap))
    }

    /// Whether retention policy protects this peer from population pruning and mesh treatment.
    pub(crate) fn peer_is_important(&self, peer_id: &PeerId) -> bool {
        let policy = self.peer_policy(peer_id);
        trace!(target: "peer-manager", ?peer_id, admission=?policy.admission(), ?policy, "peer privileges");
        policy.protects_retention()
    }

    /// Set the previous/current/next committees directly from authoritative state, every epoch.
    ///
    /// The three committees are handed to the peer store keyed by [`BlsPublicKey`], which
    /// overwrites the three slots with the complete sets, demotes any member that fell out of
    /// the window, records every member as a validator (even those whose network identity is
    /// not yet known), and forgives any bans for members already discovered. Keys in `current`
    /// and `next` with no network-learned record trigger a kad lookup (see
    /// [`Self::trigger_missing_authorities`]) — but **not** `previous`, whose peers are rotating
    /// out. The `next` committee is the most likely source of peers we have never connected to,
    /// but `current` members may also be unknown when a restart seeds the committees late (the
    /// initial epoch returned early before network setup), so chase both.
    ///
    /// Members are also lifted out of the manager's temporary-ban cache so a follow-up dial loop
    /// can reach them; members discovered only later are forgiven lazily by
    /// [`Self::add_known_peer`].
    pub(crate) fn update_committees(
        &mut self,
        previous: HashSet<BlsPublicKey>,
        current: HashSet<BlsPublicKey>,
        next: HashSet<BlsPublicKey>,
    ) {
        self.trigger_missing_authorities(&current);
        self.trigger_missing_authorities(&next);
        // restore the record of any slot member that was evicted while its cached record stayed,
        // so the membership pass below binds and trusts it again (issue #1649)
        let evicted: HashSet<BlsPublicKey> = previous
            .iter()
            .chain(&current)
            .chain(&next)
            .filter(|bls_key| {
                self.known_peers.contains_key(*bls_key) && !self.peers.has_confirmed_record(bls_key)
            })
            .copied()
            .collect();
        evicted.into_iter().for_each(|bls_key| self.upsert_cached(bls_key));
        // forgive manager-level temporary bans for any already-known members across all three slots
        self.forgive_temporarily_banned(&previous);
        self.forgive_temporarily_banned(&current);
        self.forgive_temporarily_banned(&next);
        let unban_actions = self.peers.update_committees(previous, current, next);
        self.apply_unban_actions(unban_actions);
        // bound `known_peers`: with the new committee slots in place, drop every entry that is
        // neither pinned nor a current committee member so rotated-out members and stale discovered
        // records cannot accumulate across epochs (issue #827).
        self.prune_known_peers();
        // membership comes from the local BLS key, so rotating into or out of the committee updates
        // the expected peer count on the same update that installs the new slots
        self.local_in_current_committee = self
            .local_bls_key
            .as_ref()
            .is_some_and(|key| self.peers.current_committee().contains(key));
        self.record_committee_connectivity();
        // the new slots decide where tracked keys resolve, and the prune may have demoted records
        self.record_tracked_resolution();
    }

    /// Pre-dial recovery: forgive bans for a committee so a subsequent dial loop can connect,
    /// WITHOUT mutating the committee slots.
    ///
    /// Used by the deadlock-breaker path while waiting for an epoch record; the real slot update
    /// follows shortly after via [`Self::update_committees`].
    pub(crate) fn prepare_committee_dial(&mut self, committee: HashSet<BlsPublicKey>) {
        self.forgive_temporarily_banned(&committee);
        let unban_actions = self.peers.mark_committee_for_dial(committee);
        self.apply_unban_actions(unban_actions);
    }

    /// Replace the scheduled and eligible keys this swarm tracks for export.
    ///
    /// An update for an epoch older than the held one is ignored; a repeat of the held epoch
    /// replaces it. Keys the update no longer lists lose their retained record and their lookup
    /// schedule. Past [`MAX_TRACKED_KEYS`] distinct keys the excess is left out with a bounded
    /// warning. Tracking admits nothing: membership, scoring, and the admission inputs come only
    /// from the committee update. Lookups for newly tracked keys start on the next heartbeat.
    ///
    /// Returns whether the update was accepted, that is, not ignored for an older epoch.
    pub(crate) fn update_tracked_keys(
        &mut self,
        epoch: u64,
        scheduled: HashSet<BlsPublicKey>,
        eligible: HashSet<BlsPublicKey>,
    ) -> bool {
        let left_out = self.tracked.update(epoch, scheduled, eligible);
        match left_out {
            None => {
                debug!(target: "peer-manager", epoch, "ignoring tracked keys for an older epoch")
            }
            Some(0) => trace!(target: "peer-manager", epoch, "tracked keys updated"),
            Some(left_out) => {
                bounded_warn!(Command, target: "peer-manager", epoch, left_out, max = MAX_TRACKED_KEYS, "tracked key limit reached, keys left out");
            }
        }
        self.record_tracked_resolution();
        left_out.is_some()
    }

    /// Every key of the accepted tracked sets once, scheduled keys first.
    ///
    /// These are the sets [`Self::update_tracked_keys`] holds after its epoch rule and its
    /// [`MAX_TRACKED_KEYS`] cap, so a store that follows them never tracks a key this swarm left
    /// out. The local key is included when a publication lists it.
    pub(crate) fn tracked_keys(&self) -> impl Iterator<Item = &BlsPublicKey> {
        self.tracked.keys()
    }

    /// Write the committee connectivity gauges from the current committee slot.
    ///
    /// A member expects every other member (`size - 1`); a non-member expects 0, so the committee
    /// alerts, which require expected above 0, skip it. Size and connected are written for every
    /// node, and all three gauges stay zero until a committee is known.
    fn record_committee_connectivity(&self) {
        let (size, connected) = self.peers.current_committee_connectivity();
        let expected = if self.local_in_current_committee { size.saturating_sub(1) } else { 0 };
        self.metrics.set_committee_connectivity(size, expected, connected);
    }

    /// Write the tracked-key gauges: per tracked slot, the keys other than this swarm's own and
    /// how many of them lack a signed record, plus the count of retained tracked records.
    ///
    /// Each key resolves where the admission snapshot reads it ([`Self::snapshot_record`]), so a
    /// configured binding counts as unresolved, as it does for the committee resolution gauges.
    /// Called on tracked changes, committee updates, and the heartbeat, never per swarm poll.
    fn record_tracked_resolution(&self) {
        let window = self.admission_policy.window().unwrap_or_else(|| self.peers.committee_slots());
        [("scheduled", self.tracked.scheduled()), ("eligible", self.tracked.eligible())]
            .into_iter()
            .for_each(|(slot, keys)| {
                let required = keys.iter().filter(|key| Some(**key) != self.local_bls_key);
                let expected = required.clone().count();
                let unresolved = required
                    .filter(|key| {
                        let (_, _, signed) = self.snapshot_record(key, window);
                        !signed
                    })
                    .count();
                self.metrics.set_tracked_resolution(slot, expected, unresolved);
            });
        self.metrics.set_tracked_records(self.tracked.record_count());
    }

    /// Drop cached network info for peers no longer worth tracking, bounding `known_peers`.
    ///
    /// Run after every committee rotation. An entry survives only if it is pinned (an
    /// operator-provisioned trusted/bootstrap/explicit peer) or its key still sits in a tracked
    /// committee slot, so members that rotated out — and any stale kad-discovered records — cannot
    /// accumulate across epochs. `known_peers` is thereby bounded by the operator-configured set
    /// plus the three committee slots. Evicting a still-relevant peer only forces a fresh kad
    /// lookup if it becomes a committee member again, which is the intended discovery flow.
    ///
    /// An evicted key that is still tracked keeps its learned record in the tracked map, under
    /// the same freshness rule as any other tracked record; a config stub is not a record and is
    /// never moved. A tracked record is never promoted back into this cache.
    ///
    /// The first prune after startup also drops the peer-store record, and with it the peer-id
    /// binding, of every restored key it evicts whose peer has not been dialed or connected
    /// since ([`Self::add_restored_peer`]). A peer that has connected keeps its record for the
    /// ordinary peer pruning.
    fn prune_known_peers(&mut self) {
        let observed = now();
        let demoted: Vec<_> = self
            .known_peers
            .iter()
            .filter(|(bls_key, _)| {
                !self.pinned_peers.contains(*bls_key)
                    && !self.peers.is_committee_member(bls_key)
                    && !self.stub_records.contains(*bls_key)
                    && self.is_tracked_key(bls_key)
            })
            .map(|(bls_key, info)| {
                let timestamp = self.known_timestamps.get(bls_key).copied().unwrap_or_else(|| {
                    crate::freshness::RecordTimestamp::legacy(info.timestamp, observed)
                });
                (*bls_key, info.clone(), timestamp)
            })
            .collect();
        let pinned = &self.pinned_peers;
        let peers = &self.peers;
        self.known_peers
            .retain(|bls_key, _| pinned.contains(bls_key) || peers.is_committee_member(bls_key));
        // keep the stub set a subset of `known_peers`; a no-op while every stub is pinned
        let known = &self.known_peers;
        self.stub_records.retain(|bls_key| known.contains_key(bls_key));
        self.known_timestamps.retain(|bls_key, _| known.contains_key(bls_key));
        for bls_key in std::mem::take(&mut self.restored_peers) {
            if !self.known_peers.contains_key(&bls_key) {
                self.peers.evict_unconnected(bls_key);
            }
        }
        // the committee update running this prune refreshes the tracked gauges once afterwards
        demoted.into_iter().for_each(|(bls_key, info, timestamp)| {
            self.retain_tracked(bls_key, info, timestamp, observed);
        });
    }

    /// Lift any already-known committee members out of the manager's temporary-ban cache.
    ///
    /// The temporary-ban cache is a network-layer reconnection guard kept separate from peer state;
    /// committee members must bypass it so they can be (re)dialed. Members with no known network
    /// info yet are skipped here and forgiven lazily once discovered (see
    /// [`Self::add_known_peer`]).
    fn forgive_temporarily_banned(&mut self, committee: &HashSet<BlsPublicKey>) {
        for bls_key in committee {
            if let Some((peer_id, _)) = self.auth_to_peer(*bls_key) {
                if self.temporarily_banned.remove(&peer_id) {
                    bounded_warn!(PeerState, target: "peer-manager", ?peer_id, "removed committee member from temporarily banned list");
                }
            }
        }
    }

    /// Emit a [`PeerEvent::MissingAuthorities`] for any committee keys with no network-learned
    /// record so kad discovery can chase them.
    fn trigger_missing_authorities(&mut self, committee: &HashSet<BlsPublicKey>) {
        let missing: Vec<BlsPublicKey> =
            committee.iter().filter(|k| self.record_unlearned(k)).copied().collect();
        if !missing.is_empty() {
            self.events.push_back(PeerEvent::MissingAuthorities(missing));
        }
    }

    /// Emit a [`PeerEvent::MissingAuthorities`] for window keys with no learned record or with
    /// an outdated cached record. A Closed swarm cannot learn a rotated network key by
    /// connection, so this lookup is its automatic path to the new binding.
    fn trigger_window_lookups(&mut self, window: &HashSet<BlsPublicKey>) {
        let observed = now();
        let lookups: Vec<BlsPublicKey> = window
            .iter()
            .filter(|key| self.record_unlearned(key) || self.record_outdated(key, observed))
            .copied()
            .collect();
        if !lookups.is_empty() {
            self.events.push_back(PeerEvent::MissingAuthorities(lookups));
        }
    }

    /// Whether the cached record for `bls_key` was signed more than the record age limit ago.
    fn record_outdated(&self, bls_key: &BlsPublicKey, observed: tn_types::TimestampSec) -> bool {
        self.known_peers
            .get(bls_key)
            .is_some_and(|info| self.signed_past_max_age(info.timestamp, observed))
    }

    /// Whether a record signed at `signed` is older than the record age limit at `observed`.
    ///
    /// Without a configured limit no record ages.
    fn signed_past_max_age(
        &self,
        signed: tn_types::TimestampSec,
        observed: tn_types::TimestampSec,
    ) -> bool {
        self.record_max_age
            .is_some_and(|max_age| observed.saturating_sub(signed) > max_age.as_secs())
    }

    /// Emit a [`PeerEvent::MissingAuthorities`] for configured hubs whose record is unresolved
    /// and whose lookup backoff has elapsed.
    ///
    /// Only `trusted_dials` keys are queried, never bootstrap entries outside the committee.
    /// `connected` limits the lookup to that peer's own key. Each lookup doubles the hub's delay,
    /// from the heartbeat interval up to [`TRUSTED_LOOKUP_MAX`], so a key that never resolves (a
    /// hub offline past the record TTL, or a conflicting `trusted_nodes` binding) has a bounded
    /// lookup rate, and so does the conflict `warn!`. The delay resets once the record resolves.
    fn trigger_trusted_lookups(&mut self, connected: Option<&PeerId>) {
        let now = Instant::now();
        let initial = self.heartbeat.period();
        let unresolved: HashSet<BlsPublicKey> =
            self.trusted_dials.keys().filter(|bls| self.record_unlearned(bls)).copied().collect();
        let missing: Vec<BlsPublicKey> = self
            .trusted_dials
            .iter_mut()
            .filter(|(_, dial)| {
                connected.is_none_or(|peer_id| PeerId::from(dial.info.pubkey.clone()) == *peer_id)
            })
            .filter_map(|(bls, dial)| {
                if !unresolved.contains(bls) {
                    dial.lookup_backoff = initial;
                    dial.lookup_next = now;
                    return None;
                }
                if now < dial.lookup_next {
                    return None;
                }
                dial.lookup_next = now + dial.lookup_backoff;
                dial.lookup_backoff = dial.lookup_backoff.saturating_mul(2).min(TRUSTED_LOOKUP_MAX);
                Some(*bls)
            })
            .collect();
        if !missing.is_empty() {
            self.events.push_back(PeerEvent::MissingAuthorities(missing));
        }
    }

    /// Emit a [`PeerEvent::MissingRecords`] of [`LookupClass::Tracked`] for tracked keys whose
    /// record is missing or outdated and whose lookup is due.
    ///
    /// At most [`TRACKED_LOOKUPS_PER_HEARTBEAT`] keys are queried per call. Each key backs off
    /// from [`TRACKED_LOOKUP_INITIAL`], doubling up to [`TRACKED_LOOKUP_MAX`], while it stays
    /// unresolved, so a key that never resolves costs at most one query per maximum delay. The
    /// schedule resets once the key no longer needs a lookup.
    fn trigger_tracked_lookups(&mut self) {
        let observed = now();
        let wanted: HashSet<BlsPublicKey> = self
            .tracked
            .keys()
            .filter(|bls_key| self.tracked_lookup_wanted(bls_key, observed))
            .copied()
            .collect();
        let due = self.tracked.due_lookups(
            &wanted,
            Instant::now(),
            TRACKED_LOOKUPS_PER_HEARTBEAT,
            TRACKED_LOOKUP_INITIAL,
            TRACKED_LOOKUP_MAX,
        );
        if !due.is_empty() {
            trace!(target: "peer-manager", ?due, "requesting tracked kad records");
            self.events.push_back(PeerEvent::MissingRecords(due, LookupClass::Tracked));
        }
    }

    /// Whether a tracked key needs a kad lookup: it has no retained record, or only one signed
    /// longer ago than the record age limit that also governs window records.
    ///
    /// A key in a committee slot or pinned is resolved into `known_peers` by the committee and
    /// hub lookups, so it is never queried as a tracked key.
    fn tracked_lookup_wanted(
        &self,
        bls_key: &BlsPublicKey,
        observed: tn_types::TimestampSec,
    ) -> bool {
        self.is_tracked_key(bls_key)
            && !self.peers.is_committee_member(bls_key)
            && !self.pinned_peers.contains(bls_key)
            && self
                .tracked
                .record(bls_key)
                .is_none_or(|info| self.signed_past_max_age(info.timestamp, observed))
    }

    /// Whether no network-learned record is cached for `bls_key` — either nothing is cached at
    /// all, or the entry is still an operator-provisioned stub.
    fn record_unlearned(&self, bls_key: &BlsPublicKey) -> bool {
        !self.known_peers.contains_key(bls_key) || self.stub_records.contains(bls_key)
    }

    /// Apply unban actions returned by the peer store.
    fn apply_unban_actions(&mut self, actions: Vec<(PeerId, PeerAction)>) {
        for (peer_id, action) in actions {
            self.apply_peer_action(peer_id, action);
        }
    }

    /// Add a locally provisioned known peer and pin it against eviction.
    ///
    /// Used for operator-driven entries only — trusted/explicit peers (bootstrap peers go through
    /// [`Self::add_bootstrap_peer`]) — whose count is bounded by node configuration. Pinned
    /// entries survive committee rotation (see [`Self::prune_known_peers`]). Records restored
    /// from local persistence at startup do NOT use this method precisely because they must not
    /// pin — they go through [`Self::add_restored_peer`]. The attacker-reachable kad discovery
    /// path instead uses [`Self::add_discovered_peer_with_timestamp`], bounded to committee
    /// membership. The entry is marked as a config stub so discovery still chases the peer's own
    /// signed record.
    pub(crate) fn add_known_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.pinned_peers.insert(bls_key);
        self.cache_known_peer(bls_key, info);
        self.stub_records.insert(bls_key);
    }

    /// Add a peer record restored from the persisted kad store at startup, WITHOUT pinning it.
    ///
    /// Restored records are kad-discovered cache, not operator-provisioned peers: the persisted
    /// store's contents are peer-fillable because the node stores arbitrary signature-valid
    /// third-party records as its DHT storage duty. Pinning them would let a restart convert
    /// attacker-fillable store entries into permanently pinned `known_peers` entries, so restored
    /// entries are deliberately NOT pinned — they survive only until the first
    /// [`Self::update_committees`] prunes non-members, restoring the issue #827 committee bound.
    ///
    /// Caching a restored record also binds its peer id in the peer store. The store persists
    /// rows for tracked keys too, which must never be bound, so the key is remembered and that
    /// first prune removes the binding of every evicted key whose peer has not been dialed or
    /// connected since startup.
    pub(crate) fn add_restored_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.cache_known_peer(bls_key, info);
        self.restored_peers.insert(bls_key);
    }

    /// Restore a persisted admission ceiling without resetting it to the startup clock.
    pub(crate) fn restore_record_timestamp(
        &mut self,
        bls_key: BlsPublicKey,
        timestamp: crate::freshness::RecordTimestamp,
    ) {
        if self.known_peers.contains_key(&bls_key) {
            self.known_timestamps.insert(bls_key, timestamp);
        }
    }

    /// Reuse an admitted record's metadata while excluding locally provisioned stubs.
    pub(crate) fn record_timestamp(
        &self,
        bls_key: &BlsPublicKey,
        signed: tn_types::TimestampSec,
    ) -> Option<crate::freshness::RecordTimestamp> {
        self.known_timestamps
            .get(bls_key)
            .copied()
            .filter(|timestamp| !self.stub_records.contains(bls_key) && timestamp.matches(signed))
    }

    /// Add an operator-configured bootstrap peer: always pin it, but never overwrite an existing
    /// `known_peers` record.
    ///
    /// Bootstrap peers are operator-provisioned and bounded by node configuration, so they must
    /// always be pinned — under unpinned restore, skipping keys that already resolve (the old
    /// handler pattern) would leave a bootstrap peer with a restored record unpinned, and it
    /// would be pruned at the first committee rotation. An existing `known_peers` entry (e.g. a
    /// richer record restored from persistence, which may carry fresher multiaddrs/rpc info) is
    /// not overwritten by the config-derived stub, preserving the don't-overwrite contract of
    /// the [`AddBootstrapPeers`](crate::types::NetworkCommand) command. Only an entry this call
    /// actually inserts is marked as a stub: a learned record that was already cached stays
    /// learned.
    pub(crate) fn add_bootstrap_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        self.admission_operator_peers.insert(bls_key, info.pubkey.clone().into());
        self.bootstrap_keys.insert(bls_key);
        self.pinned_peers.insert(bls_key);
        if !self.known_peers.contains_key(&bls_key) {
            self.cache_known_peer(bls_key, info);
            self.stub_records.insert(bls_key);
        }
    }

    /// Atomically validate and seed a swarm's local launch bindings.
    ///
    /// Matching entries use the launch address. Unrelated bootstrap/trusted entries survive.
    /// Only operator-provisioned data can fail the batch: a contradictory inventory, or a
    /// configured bootstrap/trusted stub that contradicts it. Such a failure inserts nothing.
    ///
    /// A cached record that is not a stub was restored from the kad store or learned from the
    /// network, and any peer can fill that store. A contradictory record of that kind is dropped
    /// with a warning and never stops startup. The kad store row stays in place:
    /// [`Self::cache_known_peer`] rejects it against the inventory from here on, and the next
    /// restart drops it again. The seeding upserts re-key the peer store, so no identity binding
    /// of a dropped record survives.
    ///
    /// A learned record that already carries the launch binding is kept, as in
    /// [`Self::add_bootstrap_peer`]: it is pinned and takes the launch address, but keeps its
    /// signed timestamp, its RPC info and its learned status. Seeding provides dial hints only;
    /// membership still comes from the committee update command.
    pub(crate) fn seed_committee_peers(
        &mut self,
        peers: BTreeMap<BlsPublicKey, tn_types::P2pNode>,
    ) -> NetworkResult<()> {
        peers.iter().try_for_each(|(key, peer)| {
            let peer_id = PeerId::from(peer.network_key.clone());
            let invalid = |reason: String| {
                NetworkError::ProtocolError(format!(
                    "committee_peers: BLS key {key}, network identity {peer_id}: {reason}"
                ))
            };
            let reseeded = self.committee_peers.get(key).is_some_and(|configured| {
                configured.network_key != peer.network_key
                    || configured.network_address != peer.network_address
            });
            let bad_address = peer.network_address.is_empty()
                || peer.network_address.iter().any(
                    |protocol| matches!(protocol, Protocol::P2p(address_id) if address_id != peer_id),
                );
            let shared = peers
                .iter()
                .chain(self.committee_peers.iter())
                .find(|(other_key, other)| {
                    *other_key != key && other.network_key == peer.network_key
                })
                .map(|(other_key, _)| *other_key);
            let configured = self
                .known_peers
                .iter()
                .find(|(known_key, known)| {
                    self.stub_records.contains(*known_key)
                        && Self::contradicts_launch_binding(known_key, known, key, peer)
                })
                .map(|(known_key, _)| *known_key);
            match () {
                () if reseeded => Err(invalid(
                    "the inventory already seeded another network key or address".to_owned(),
                )),
                () if bad_address => Err(invalid(
                    "the address is empty or its /p2p component names another identity".to_owned(),
                )),
                () => shared
                    .map(|other| format!("the inventory also assigns it to BLS key {other}"))
                    .or_else(|| {
                        configured.map(|other| {
                            format!("a configured bootstrap/trusted entry for {other} contradicts it")
                        })
                    })
                    .map_or(Ok(()), |reason| Err(invalid(reason))),
            }
        })?;
        // every hard failure is ruled out; what still contradicts the inventory is peer-fillable
        // cache (restored or learned), so drop it instead of failing startup
        let dropped: Vec<(BlsPublicKey, BlsPublicKey, PeerId)> = self
            .known_peers
            .iter()
            .filter(|(known_key, _)| !self.stub_records.contains(*known_key))
            .filter_map(|(known_key, known)| {
                peers
                    .iter()
                    .find(|(key, peer)| {
                        Self::contradicts_launch_binding(known_key, known, key, peer)
                    })
                    .map(|(key, _)| (*known_key, *key, PeerId::from(known.pubkey.clone())))
            })
            .collect();
        dropped.into_iter().for_each(|(cached_key, inventory_key, cached_id)| {
            bounded_warn!(PeerState,
                target: "peer-manager",
                ?inventory_key,
                ?cached_key,
                ?cached_id,
                "dropping cached peer record that contradicts committee_peers"
            );
            self.known_peers.remove(&cached_key);
        });
        self.committee_peers.extend(peers.clone());
        peers.into_iter().for_each(|(key, peer)| {
            self.trusted_dials.get_mut(&key).iter_mut().for_each(|dial| {
                dial.info.multiaddrs = vec![peer.network_address.clone()];
            });
            if self.record_unlearned(&key) {
                self.add_known_peer(
                    key,
                    NetworkInfo {
                        pubkey: peer.network_key,
                        multiaddrs: vec![peer.network_address],
                        timestamp: tn_types::now(),
                        rpc: peer.rpc,
                    },
                );
            } else {
                // a learned record with the launch binding: pin it and re-cache it so the launch
                // address applies, without discarding its signed timestamp and rpc
                self.pinned_peers.insert(key);
                self.known_peers
                    .remove(&key)
                    .into_iter()
                    .for_each(|known| self.cache_known_peer(key, known));
            }
        });
        Ok(())
    }

    /// Whether a cached record contradicts a launch binding in either direction: the same BLS
    /// key under another network key, or another BLS key under the same network key.
    fn contradicts_launch_binding(
        known_key: &BlsPublicKey,
        known: &NetworkInfo,
        key: &BlsPublicKey,
        peer: &tn_types::P2pNode,
    ) -> bool {
        (known_key == key) != (known.pubkey == peer.network_key)
    }

    /// Add a peer learned from the DHT for a committee member, an operator-pinned key, or a
    /// scheduled or eligible key.
    ///
    /// Unlike [`Self::add_known_peer`], this path is reachable by any remote peer: a
    /// signature-valid kad record only proves the publisher owns the network key it advertises,
    /// not that the advertised [`BlsPublicKey`] belongs to any committee. Caching every such
    /// record would let a peer grow `known_peers` without bound by publishing records for endless
    /// fresh keys (issue #827). A record takes one of three branches. A member of a committee slot
    /// or an operator-pinned key is cached in `known_peers`, bounded by the window and by local
    /// configuration. A scheduled or eligible key is retained for export only, through
    /// [`Self::retain_tracked`], which binds no identity and is bounded by [`MAX_TRACKED_KEYS`].
    /// Any other key is dropped. Kad lookups are triggered for window members, for the upcoming
    /// committees the epoch manager prefetches through [`Self::find_authorities`], for tracked
    /// keys (see [`Self::trigger_tracked_lookups`]), and for configured trusted hubs (see
    /// [`Self::trigger_trusted_lookups`]), so an indirect lookup can confirm a hub's identity
    /// after its first connection was interrupted before the signed record arrived.
    #[cfg(test)]
    pub(crate) fn add_discovered_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        let timestamp = crate::freshness::RecordTimestamp::admit(info.timestamp, now());
        self.add_discovered_peer_with_timestamp(bls_key, info, timestamp);
    }

    /// Promote a query winner while preserving the ceiling fixed when its result arrived.
    ///
    /// A key outside every committee slot and the pinned set is retained only when it is tracked,
    /// through [`Self::retain_tracked`], which binds no identity.
    pub(crate) fn add_discovered_peer_with_timestamp(
        &mut self,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
        timestamp: crate::freshness::RecordTimestamp,
    ) {
        let cacheable =
            self.peers.is_committee_member(&bls_key) || self.pinned_peers.contains(&bls_key);
        if !cacheable && self.is_tracked_key(&bls_key) {
            if self.retain_tracked(bls_key, info, timestamp, now()) {
                self.record_tracked_resolution();
            }
        } else if !cacheable {
            trace!(
                target: "peer-manager",
                ?bls_key,
                "dropping discovered peer record for unconfigured non-committee key"
            );
        } else if self.kad_timestamp_is_stale(&bls_key, timestamp, now()) {
            trace!(
                target: "peer-manager",
                ?bls_key,
                "dropping stale discovered peer record"
            );
            // a query result has no connection source, so the dropped record's own network key
            // stands in for it and must match the cached record
            self.rebind_from_cache(bls_key, info.pubkey.into());
        } else {
            self.cache_known_peer_with_timestamp(bls_key, info, timestamp);
        }
    }

    /// Record an inbound kad `PutRecord` from `source` and classify it against the
    /// per-source rate and the budget that untrusted sources share.
    ///
    /// Counts one message per call in a [`PUT_RECORD_RATE_WINDOW`] tumbling window. A source
    /// past [`MAX_PUT_RECORDS_PER_WINDOW`] has its records shed before the expensive
    /// signature verify and store write; only a source past
    /// [`PUT_RECORD_PENALTY_THRESHOLD`] is flagged for a penalty, once per window below
    /// [`PUT_RECORD_DISCONNECT_THRESHOLD`] and on every message above that ceiling.
    /// Untracked sources are shed without a penalty when [`MAX_RATE_WINDOWS`] is full.
    /// A record under the per-source limit then takes one token from [`PutRecordBudget`];
    /// when that budget is empty, the record is shed without a penalty. Validator, operator,
    /// and bootstrap sources are exempt from that budget, but not from the per-source window.
    /// The local node's own id is never limited, and live budgets survive disconnects.
    /// Shed, flood, and budget outcomes each bump the rate-limit metric.
    pub(crate) fn put_record_rate_limited(&mut self, source: PeerId) -> PutRecordRate {
        self.put_record_rate_limited_at(source, Instant::now())
    }

    /// [`Self::put_record_rate_limited`] at an explicit `now`.
    fn put_record_rate_limited_at(&mut self, source: PeerId, now: Instant) -> PutRecordRate {
        if self.is_local_peer(&source) {
            PutRecordRate::Allowed
        } else if self.put_record_windows.len() >= MAX_RATE_WINDOWS
            && !self.put_record_windows.contains_key(&source)
        {
            self.metrics.record_put_record_rate_limited(&PutRecordRate::Shed);
            PutRecordRate::Shed
        } else {
            let window = self.put_record_windows.entry(source).or_insert(PutRecordWindow {
                count: 0,
                started: now,
                penalized: false,
            });
            let window_expired = now.duration_since(window.started) >= PUT_RECORD_RATE_WINDOW;
            if window_expired {
                window.count = 1;
                window.started = now;
                window.penalized = false;
            } else {
                window.count = window.count.saturating_add(1);
            }
            let rate = match () {
                () if window.count <= MAX_PUT_RECORDS_PER_WINDOW => PutRecordRate::Allowed,
                () if window.count > PUT_RECORD_DISCONNECT_THRESHOLD => PutRecordRate::Flooding,
                () if window.count > PUT_RECORD_PENALTY_THRESHOLD && !window.penalized => {
                    window.penalized = true;
                    PutRecordRate::Flooding
                }
                () => PutRecordRate::Shed,
            };
            match rate {
                PutRecordRate::Allowed => self.put_record_budget_rate(&source, now),
                PutRecordRate::Shed | PutRecordRate::Flooding => {
                    self.metrics.record_put_record_rate_limited(&rate);
                    rate
                }
            }
        }
    }

    /// Take one token from the shared inbound `PutRecord` budget unless `source` is exempt.
    ///
    /// An exempt source never spends a token. An empty budget sheds the record without a
    /// penalty and bumps the `budget` rate-limit metric.
    fn put_record_budget_rate(&mut self, source: &PeerId, now: Instant) -> PutRecordRate {
        if self.peer_policy(source).exempts_shared_record_budget()
            || self.put_record_budget.try_take(now)
        {
            PutRecordRate::Allowed
        } else {
            self.metrics.record_put_record_budget_shed();
            PutRecordRate::Shed
        }
    }

    /// Admit a peer record pushed to us over the peer's own authenticated connection (a kad PUT
    /// whose `source` is the sending peer).
    ///
    /// A committee member is cached exactly as via [`Self::add_discovered_peer_with_timestamp`].
    ///
    /// A pinned peer (operator-provisioned trusted/bootstrap/explicit) is admitted the same way
    /// even while it sits in no committee slot. The pinned set is bounded by node configuration,
    /// so the issue #827 bound holds, and the record's BLS signature was already verified in
    /// `peer_record_valid`. This matters for a node joining with a cold datadir: each validator
    /// pushes its record once, on first connect, which lands before the epoch loop has seeded
    /// this swarm's committee slots. Gating on membership alone would discard that push, and the
    /// config stub would then satisfy every re-discovery trigger until the next kad republish.
    /// The stub exemption in [`Self::kad_timestamp_is_stale`] lets the real record replace the
    /// stub; once it has, the usual timestamp monotonicity guards the learned record.
    ///
    /// A non-committee, unpinned peer that advertises its OWN record - the authenticated kad-put
    /// `source` equals the record's advertised network identity, so libp2p has already proven the
    /// sender owns that transport key - has only its `bls_key <-> peer_id` identity confirmed in
    /// the peer store, so a live connection (for example an nvv joining the gossip mesh) is
    /// retained. It is deliberately NOT inserted into the committee-only `known_peers` cache.
    /// Because [`AllPeers::upsert_peer`] re-keys by peer id, a peer can only ever hold ONE
    /// confirmed identity for its own connection, so this is bounded by the live connection count
    /// and keeps the issue #827 bound against unbounded record injection intact. A relayed record
    /// (`source` != the advertised identity) cannot confirm an identity the sender does not
    /// control and is dropped, so this never lets a peer displace another peer's identity. An own
    /// record that would move a committee member's network key to this key is refused with a
    /// warning, as on the cache path ([`Self::member_binding_kept`]).
    ///
    /// For a tracked key outside the committee cache, the record, own or relayed, is also offered
    /// to [`Self::retain_tracked`]. That retention binds nothing, so the identity handling above
    /// is the same whether or not the key is tracked.
    pub(crate) fn add_self_advertised_peer_with_timestamp(
        &mut self,
        source: PeerId,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
        timestamp: crate::freshness::RecordTimestamp,
        observed: tn_types::TimestampSec,
    ) {
        let advertised: PeerId = info.pubkey.clone().into();
        let cacheable =
            self.peers.is_committee_member(&bls_key) || self.pinned_peers.contains(&bls_key);
        let own_record = source == advertised
            && self.trusted_binding_matches(bls_key, &info)
            && !self.committee_peers.values().any(|peer| peer.network_key == info.pubkey);
        if !cacheable
            && self.is_tracked_key(&bls_key)
            && self.retain_tracked(bls_key, info.clone(), timestamp, observed)
        {
            self.record_tracked_resolution();
        }
        match () {
            () if cacheable && self.kad_timestamp_is_stale(&bls_key, timestamp, observed) => {
                trace!(
                    target: "peer-manager",
                    ?bls_key,
                    ?source,
                    "dropping stale self-advertised record for committee member"
                );
                self.rebind_from_cache(bls_key, source);
            }
            () if cacheable => self.cache_known_peer_with_timestamp(bls_key, info, timestamp),
            () if own_record && !self.member_binding_kept(bls_key, &info) => {
                bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, ?source, "rejecting self-advertised record that moves a committee member's network key");
            }
            () if own_record => {
                trace!(
                    target: "peer-manager",
                    ?bls_key,
                    ?source,
                    "confirming self-advertised connected peer identity"
                );
                let displaced = self.peers.upsert_peer(bls_key, info.pubkey, info.multiaddrs);
                self.events.extend(displaced.map(PeerEvent::DisconnectPeer));
                // the record may carry a ban onto the connection that advertised it
                let action = self.peers.ban_carried_reputation(&source);
                self.apply_peer_action(source, action);
            }
            () => {
                trace!(
                    target: "peer-manager",
                    ?bls_key,
                    ?source,
                    "dropping non-committee relayed peer record"
                );
            }
        }
    }

    /// Admit a verified test advertisement under the ordinary local clock policy.
    #[cfg(test)]
    pub(crate) fn add_self_advertised_peer(
        &mut self,
        source: PeerId,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
    ) {
        let observed = now();
        let timestamp = crate::freshness::RecordTimestamp::admit(info.timestamp, observed);
        self.add_self_advertised_peer_with_timestamp(source, bls_key, info, timestamp, observed);
    }

    /// Number of distinct multiaddrs currently retained for `peer_id`, if it is tracked.
    #[cfg(test)]
    pub(crate) fn peer_multiaddr_count(&self, peer_id: &PeerId) -> Option<usize> {
        self.peers.get_peer(peer_id).map(|peer| peer.multiaddr_count())
    }

    /// Refill the shared inbound `PutRecord` budget to its burst.
    #[cfg(test)]
    pub(crate) fn refill_put_record_budget(&mut self) {
        self.put_record_budget = PutRecordBudget::new(Instant::now());
    }

    /// Check whether a kad-sourced record fails the shared local freshness policy.
    ///
    /// Mirrors the store-side freshness check so kad-sourced ordinary records never regress
    /// a fresher `known_peers` entry. Clamped entries permit bounded repair. Query results reach
    /// the cache without passing through the store, so the store-side check alone cannot protect
    /// it. Equal signed timestamps keep the existing entry (the same rule as the
    /// store side). Operator-provisioned paths bypass this guard structurally: they all stamp
    /// `timestamp: now()` when building the [`NetworkInfo`] (the `AddTrustedPeerAndDial` /
    /// `AddExplicitPeer` / `AddBootstrapPeers` handlers in consensus.rs), and
    /// [`Self::add_bootstrap_peer`] never overwrites an existing entry at all.
    ///
    /// Stub entries (`stub_records`) are exempt from the comparison in the other direction too:
    /// a stub's timestamp is a local provisioning stamp, not a peer-signed record timestamp, and
    /// a signed record may predate local provisioning. Comparing these timestamps could delay
    /// learning the peer's current multiaddrs and advertised RPC until a later publication.
    /// A signed record may therefore always replace a stub, which is the upgrade flow
    /// for trusted/bootstrap/explicit peers. The exemption ends with the stub: once a learned
    /// record is cached under a pinned key its timestamp IS peer-signed, and monotonicity applies
    /// so a relayed or replayed older record cannot regress it. Keying the exemption on
    /// `pinned_peers` instead would leave every operator-provisioned validator open to that
    /// regression for the life of the process, because pins are never cleared.
    fn kad_timestamp_is_stale(
        &self,
        bls_key: &BlsPublicKey,
        timestamp: crate::freshness::RecordTimestamp,
        observed: tn_types::TimestampSec,
    ) -> bool {
        !self.stub_records.contains(bls_key)
            && self.known_peers.get(bls_key).is_some_and(|existing| {
                let cached = self.known_timestamps.get(bls_key).copied().unwrap_or_else(|| {
                    crate::freshness::RecordTimestamp::legacy(existing.timestamp, observed)
                });
                !timestamp.supersedes(cached, observed)
            })
    }

    /// Restore the evicted `Confirmed` record of `bls_key` from its cached record when a refreshed
    /// copy of that record is dropped as stale or identical (issue #1649).
    ///
    /// The cache path skips a dropped record, so without this a member whose record was evicted
    /// keeps its `known_peers` entry but no `bls_by_peer_id` binding, and loses its validator
    /// identity at this node until it signs a newer record. The binding is restored only when
    /// `source` is unbound, the cached entry is a network-learned record (not a stub), and the
    /// cached network key derives `source`. A sender can therefore only restore the binding the
    /// cache already holds, never bind a key to another peer id. The cached record and its
    /// timestamp are not changed, so freshness ordering is unchanged. Committee membership is
    /// then applied, and a ban the restored record carries is started or completed, as on the
    /// cache path.
    fn rebind_from_cache(&mut self, bls_key: BlsPublicKey, source: PeerId) {
        let restore = self.peers.bls_for_peer(&source).is_none()
            && !self.stub_records.contains(&bls_key)
            && self
                .known_peers
                .get(&bls_key)
                .is_some_and(|info| PeerId::from(info.pubkey.clone()) == source);
        if restore {
            trace!(target: "peer-manager", ?bls_key, ?source, "re-binding peer from cached record");
            self.upsert_cached(bls_key);
            let unban_actions = self.peers.apply_membership_if_committee(bls_key);
            self.apply_unban_actions(unban_actions);
            // the restored binding can merge over a banned record, as on the cache path
            let action = self.peers.ban_carried_reputation(&source);
            self.apply_peer_action(source, action);
        }
    }

    /// Re-insert the `Confirmed` record of `bls_key` into the peer store from its `known_peers`
    /// entry.
    ///
    /// Leaves `known_peers`, `stub_records` and `known_timestamps` unchanged. A no-op when nothing
    /// is cached for `bls_key`.
    fn upsert_cached(&mut self, bls_key: BlsPublicKey) {
        let cached = self
            .known_peers
            .get(&bls_key)
            .map(|info| (info.pubkey.clone(), info.multiaddrs.clone()));
        cached.into_iter().for_each(|(pubkey, multiaddrs)| {
            let displaced = self.peers.upsert_peer(bls_key, pubkey, multiaddrs);
            self.events.extend(displaced.map(PeerEvent::DisconnectPeer));
        });
    }

    /// Validate the advertised endpoint, register the peer's network identity, cache its info, and
    /// close the committee trust window if it belongs to a tracked slot.
    ///
    /// Shared body of the known-peer insertion paths; the caller decides whether the entry is
    /// pinned or admitted at all. Every record reaching this point is treated as network-learned
    /// (kad discovery, a self-advertised push, or a restore from persistence), so any stub mark
    /// for the key is cleared; the operator-provisioned callers re-mark their entry afterwards.
    fn cache_known_peer(&mut self, bls_key: BlsPublicKey, info: NetworkInfo) {
        let timestamp = crate::freshness::RecordTimestamp::admit(info.timestamp, now());
        self.cache_known_peer_with_timestamp(bls_key, info, timestamp);
    }

    /// Reject both directions of a learned binding that contradicts a configured hub.
    fn trusted_binding_matches(&self, bls_key: BlsPublicKey, info: &NetworkInfo) -> bool {
        self.trusted_dials.iter().all(|(expected_bls, dial)| {
            (*expected_bls != bls_key || dial.info.pubkey == info.pubkey)
                && (dial.info.pubkey != info.pubkey || *expected_bls == bls_key)
        })
    }

    /// Update identity, addresses and RPC info together with their local ordering metadata.
    fn cache_known_peer_with_timestamp(
        &mut self,
        bls_key: BlsPublicKey,
        mut info: NetworkInfo,
        timestamp: crate::freshness::RecordTimestamp,
    ) {
        if !self.trusted_binding_matches(bls_key, &info) {
            bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, "ignoring record that contradicts configured hub identity");
        } else if !self.launch_binding_matches(bls_key, &info) {
            bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, "rejecting record that contradicts launch inventory");
        } else if !self.member_binding_kept(bls_key, &info) {
            bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, "rejecting record that moves a committee member's network key");
        } else {
            if let Some(peer) = self.committee_peers.get(&bls_key) {
                let signed =
                    std::mem::replace(&mut info.multiaddrs, vec![peer.network_address.clone()]);
                self.launch_record_addrs.insert(bls_key, signed);
            }
            self.cache_compatible_peer_with_timestamp(bls_key, info, timestamp);
        }
    }

    /// Reject a record that would move the network key of a committee member to a key outside
    /// every committee.
    ///
    /// Such a record moves the member's peer store record under `bls_key`, and the ban check
    /// after it can then close and ban the member's connection for `bls_key`'s ban. It needs the
    /// member's co-signature, so only the member's operator can produce one, but no honest node
    /// needs it: a node derives its network key from its BLS key, so two BLS keys never share a
    /// network key. [`Self::launch_binding_matches`] already covers members in the launch
    /// inventory; this covers members whose network key was learned from their own record.
    fn member_binding_kept(&self, bls_key: BlsPublicKey, info: &NetworkInfo) -> bool {
        let peer_id: PeerId = info.pubkey.clone().into();
        self.peers.is_committee_member(&bls_key)
            || self
                .peers
                .bls_for_peer(&peer_id)
                .is_none_or(|bound| bound == bls_key || !self.peers.is_committee_member(&bound))
    }

    /// Check both directions of a launch BLS/network binding before mutating peer identity.
    fn launch_binding_matches(&self, bls_key: BlsPublicKey, info: &NetworkInfo) -> bool {
        self.committee_peers.get(&bls_key).is_none_or(|peer| peer.network_key == info.pubkey)
            && !self
                .committee_peers
                .iter()
                .any(|(key, peer)| *key != bls_key && peer.network_key == info.pubkey)
    }

    /// Whether `bls_key` is scheduled or eligible and is not this swarm's own key.
    fn is_tracked_key(&self, bls_key: &BlsPublicKey) -> bool {
        Some(*bls_key) != self.local_bls_key && self.tracked.contains(bls_key)
    }

    /// Retain a verified record of a tracked key for export, outside the committee cache.
    ///
    /// The caller has checked that the key is tracked. A record that contradicts a configured hub
    /// or a launch binding, in either direction, is refused as on the committee cache path, and a
    /// record that does not supersede the held one is dropped. Nothing here touches the peer
    /// store, `known_peers`, or [`Self::peer_to_bls`]. Returns whether the record was kept.
    fn retain_tracked(
        &mut self,
        bls_key: BlsPublicKey,
        info: NetworkInfo,
        timestamp: crate::freshness::RecordTimestamp,
        observed: tn_types::TimestampSec,
    ) -> bool {
        if !self.trusted_binding_matches(bls_key, &info) {
            bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, "ignoring tracked record that contradicts configured hub identity");
            false
        } else if !self.launch_binding_matches(bls_key, &info) {
            bounded_warn!(PeerRecord, target: "peer-manager", ?bls_key, "ignoring tracked record that contradicts launch inventory");
            false
        } else if self.tracked.retain(bls_key, info, timestamp, observed) {
            trace!(target: "peer-manager", ?bls_key, "retaining tracked peer record");
            true
        } else {
            trace!(target: "peer-manager", ?bls_key, "dropping stale tracked peer record");
            false
        }
    }

    /// Cache a compatible binding together with its original local ordering metadata.
    fn cache_compatible_peer_with_timestamp(
        &mut self,
        bls_key: BlsPublicKey,
        mut info: NetworkInfo,
        timestamp: crate::freshness::RecordTimestamp,
    ) {
        // signature verification proves authenticity but not scheme correctness; drop a
        // malformed advertised endpoint so only well-formed RPC info is ever cached in
        // `known_peers`. the rest of the (signed, authentic) record is still usable.
        info.rpc = info.rpc.filter(|rpc| {
            rpc.validate()
                .inspect_err(|err| {
                    bounded_warn!(PeerRecord,
                        target: "peer-manager",
                        ?err,
                        ?bls_key,
                        "dropping malformed advertised RPC endpoint from peer record"
                    );
                })
                .is_ok()
        });
        trace!(target: "peer-manager", ?bls_key, "adding known peer");
        let bound: PeerId = info.pubkey.clone().into();
        let displaced =
            self.peers.upsert_peer(bls_key, info.pubkey.clone(), info.multiaddrs.clone());
        self.events.extend(displaced.map(PeerEvent::DisconnectPeer));
        self.known_peers.insert(bls_key, info);
        self.stub_records.remove(&bls_key);
        self.known_timestamps.insert(bls_key, timestamp);
        // if this newly-discovered peer belongs to a tracked committee, unban/trust it now
        // (closing the trust window) instead of waiting for the next epoch's `update_committees`.
        // `upsert_peer` just re-keyed it onto its `Confirmed` identity, so the trust pass can
        // resolve its peer id immediately.
        let unban_actions = self.peers.apply_membership_if_committee(bls_key);
        self.apply_unban_actions(unban_actions);
        // a record `upsert_peer` promoted over a banned one carries the score but not the ban:
        // start or complete it. this runs after the membership pass, so a committee member it
        // forgave is left alone (issue #1938)
        let action = self.peers.ban_carried_reputation(&bound);
        self.apply_peer_action(bound, action);
    }

    /// Find authorities for the epoch manager, upgrading configured dial hints to signed records.
    pub(crate) fn find_authorities(&mut self, authorities: Vec<BlsPublicKey>) {
        let missing: Vec<_> =
            authorities.into_iter().filter(|key| self.record_unlearned(key)).collect();

        // emit event for kad to try to discover
        trace!(target: "peer-manager", ?missing, "requesting kad records");
        self.events.push_back(PeerEvent::MissingAuthorities(missing));
    }

    /// Return the most-recently-fetched [RpcInfo] for the given authority,
    /// if any has been advertised.
    pub(crate) fn get_rpc(&self, bls_key: &BlsPublicKey) -> Option<RpcInfo> {
        self.known_peers.get(bls_key).and_then(|info| info.rpc.clone())
    }

    /// Return the advertised [RpcInfo] for every current-committee validator, and
    /// chase node records for current members whose record is still unlearned.
    ///
    /// Scoped to the current committee: pinned operator peers and previous/next
    /// committee members never appear, even if they advertised RPC info. For any
    /// current member with no network-learned record, kad discovery is (re)triggered
    /// via [`PeerEvent::MissingAuthorities`] — the same path `update_committees` takes
    /// at epoch start — so a polling caller converges as records arrive. Members with
    /// a network-learned record that carries no RPC info advertised none and are
    /// skipped without a re-fetch; members still held only as a config stub
    /// (bootstrap/trusted/explicit) are chased like unknown members, because a stub
    /// says nothing about what the peer advertises.
    pub(crate) fn current_committee_rpcs(&mut self) -> Vec<(BlsPublicKey, RpcInfo)> {
        let current = self.peers.current_committee().clone();
        self.trigger_missing_authorities(&current);
        current
            .iter()
            .filter_map(|bls| {
                self.known_peers.get(bls).and_then(|info| info.rpc.clone()).map(|rpc| (*bls, rpc))
            })
            .collect()
    }

    /// Snapshot membership and learned advertisements without racing committee rotation.
    pub(crate) fn committee_rpc_snapshot(&mut self) -> CommitteeRpcSnapshot {
        let advertisements = self.current_committee_rpcs();
        let rpcs =
            advertisements.iter().filter(|(key, _)| !self.record_unlearned(key)).cloned().collect();
        CommitteeRpcSnapshot::new(self.peers.current_committee().clone(), rpcs, advertisements)
    }

    /// Observe required remote identities in each slot using the resolution consumer's state.
    /// Self is excluded from both counts because it never needs remote discovery.
    pub(crate) fn observe_committee_resolution(&self, local_key: BlsPublicKey) {
        ["previous", "current", "next"].into_iter().zip(self.peers.committee_slots()).for_each(
            |(slot, members)| {
                let required = members.iter().filter(|key| **key != local_key);
                let expected = required.clone().count();
                let unresolved = required.filter(|key| self.record_unlearned(key)).count();
                self.metrics.set_committee_resolution(slot, expected, unresolved);
            },
        );
        self.metrics.mark_committee_observed();
    }

    /// Find the peer id for an authority.
    pub(crate) fn auth_to_peer(&self, bls_key: BlsPublicKey) -> Option<(PeerId, Vec<Multiaddr>)> {
        if let Some(NetworkInfo { pubkey, multiaddrs, .. }) = self.known_peers.get(&bls_key) {
            Some((pubkey.clone().into(), multiaddrs.clone()))
        } else {
            debug!(target: "peer-manager", ?bls_key, "unknown peer for bls key");
            None
        }
    }

    /// Find the verified BlsPublicKey binding for a known PeerId.
    ///
    /// Configuration stubs remain dial hints until a verified signed record confirms the binding.
    pub(crate) fn peer_to_bls(&self, peer_id: &PeerId) -> Option<BlsPublicKey> {
        self.peers.bls_for_peer(peer_id).filter(|bls| !self.stub_records.contains(bls))
    }

    /// Find the peer id that confirmed `bls_key` through a verified signed record.
    ///
    /// The reverse of [`Self::peer_to_bls`]: it reads the peer store, not the committee-only
    /// `known_peers` cache, so a non-committee, unpinned peer that advertised its own record
    /// resolves as well. A configuration stub is a dial hint, not a confirmed identity, so it is
    /// filtered the same way. This only routes an application penalty reported by BLS key
    /// (issue #1891); the dial and send paths keep using [`Self::auth_to_peer`].
    pub(crate) fn confirmed_peer_id(&self, bls_key: &BlsPublicKey) -> Option<PeerId> {
        self.peers.peer_id_for_bls(bls_key).filter(|_| !self.stub_records.contains(bls_key))
    }

    /// Visibility helper for behavior to evaluate pending outbound connection attempts.
    pub(super) fn can_dial(&self, peer_id: &PeerId) -> bool {
        !self.peer_banned(peer_id) && self.peers.can_dial(peer_id)
    }

    /// Extract IP addresses from multiaddrs and check if any are banned.
    ///
    /// Returns `true` if the peer has valid IP addresses and NONE are banned.
    /// Returns `false` if no valid IPs found OR any IP is banned.
    pub(super) fn has_valid_unbanned_ips(&self, multiaddrs: &[Multiaddr]) -> bool {
        let mut found_valid_ip = false;

        for addr in multiaddrs {
            if let Some(ip) = Self::extract_ip_from_multiaddr(addr) {
                found_valid_ip = true;
                if self.is_ip_banned(&ip) {
                    return false; // Early return on first banned IP
                }
            }
        }

        found_valid_ip
    }

    /// Extract IP address from a single multiaddr.
    ///
    /// Only supports IPv4 and IPv6.
    fn extract_ip_from_multiaddr(addr: &Multiaddr) -> Option<IpAddr> {
        addr.iter().find_map(|protocol| match protocol {
            Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
            Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
            _ => None,
        })
    }

    /// Check if peer is eligible for discovery.
    ///
    /// A peer is eligible if:
    /// - it is not this node's own identity
    /// - its address list is within [`MAX_MULTIADDRS_PER_PEER`]
    /// - it has at least one valid ip address (ipv4/ipv6)
    /// - none of its ip addresses are banned
    /// - it can be dialed (not connected/dialing/banned)
    /// - under effective Closed, it is in the authorized `scope`
    fn eligible_for_discovery(&self, info: &PeerInfo, scope: Option<&HashSet<PeerId>>) -> bool {
        // never add our own identity to the discovery feed; a self entry (learned
        // via kad closest-peers or peer exchange) would otherwise be selected for
        // a self-dial during the heartbeat.
        !self.is_local_peer(&info.peer_id)
            // reject entries with more addresses than an honest peer can share. An honest
            // exchange entry is a copy of a sender's stored set for that peer, which holds the
            // one address the peer most recently presented (MAX_MULTIADDRS_PER_PEER, see its
            // doc). A kad closest-peers entry carries whatever the remote responder's routing
            // table holds for that peer, which nothing upstream caps, so this is the first
            // bound on that path too. Every stored address is dialed by the discovery
            // heartbeat, so an uncapped list lets one PeerExchange message turn this node
            // into a dial-amplification proxy against attacker-chosen targets (issue #1183).
            // The heartbeat re-checks eligibility, so an oversized entry is also purged.
            && info.addrs.len() <= MAX_MULTIADDRS_PER_PEER
            && self.has_valid_unbanned_ips(&info.addrs)
            && self.peers.can_dial(&info.peer_id)
            && scope.is_none_or(|authorized| authorized.contains(&info.peer_id))
            && self.discovery_refusal(&info.peer_id).is_none()
    }

    /// Why discovery and Kademlia leave `peer_id` alone, or `None` when they may dial it (#1910).
    ///
    /// - [`DiscoveryRefusal::DialBackoff`]: its last dial failed, or its last connection this node
    ///   opened closed at once, less than [`DIAL_FAILURE_BACKOFF`] ago, it has not connected since,
    ///   and it is not exempt ([`Self::exempt_from_dial_backoff`]).
    /// - [`DiscoveryRefusal::UnlistedValidator`]: see [`Self::is_unlisted_validator`].
    ///
    /// Applies to the discovery feed and heartbeat and to every dial the peer manager did not
    /// request: Kademlia's query dials, the dial a request-response send or a stream open to a
    /// peer that is not connected starts (vote requests, batch reports, certificate fetches), and
    /// gossipsub's dials to explicit peers. It never applies to the peer manager's own dials:
    /// committee, trusted and bootstrap dials go ahead.
    pub(super) fn discovery_refusal(&self, peer_id: &PeerId) -> Option<DiscoveryRefusal> {
        if self.dial_backoff.contains(peer_id) && !self.exempt_from_dial_backoff(peer_id) {
            Some(DiscoveryRefusal::DialBackoff)
        } else if self.is_unlisted_validator(peer_id) {
            Some(DiscoveryRefusal::UnlistedValidator)
        } else {
            None
        }
    }

    /// Whether this node's BLS key sits in the current or the next committee.
    fn local_in_active_committee(&self) -> bool {
        let [_, current, next] = self.peers.committee_slots();
        self.local_bls_key.is_some_and(|key| current.contains(&key) || next.contains(&key))
    }

    /// Whether the dial back-off leaves `peer_id` out: the peer is one of this node's trusted,
    /// bootstrap, explicit or launch peers, or this node is in the current or the next committee
    /// and the peer is a member of a tracked committee slot.
    ///
    /// The back-off is for peers a node was not configured to reach. Its configured peers are the
    /// ones it depends on most: an observer follows the network through them, and a back-off left
    /// by one failed reconnect to a restarted hub would refuse its requests and sync streams to the
    /// hub for minutes. A committee member also sends its vote requests, batch reports and
    /// certificate fetches to every member whether or not they are connected, and the dials those
    /// sends start are how it reconnects to a member mid-epoch, so a back-off left by an outage
    /// would refuse them for minutes after the network recovered.
    fn exempt_from_dial_backoff(&self, peer_id: &PeerId) -> bool {
        self.peers.bls_for_peer(peer_id).is_some_and(|bls_key| {
            self.pinned_peers.contains(&bls_key)
                || self.admission_operator_peers.contains_key(&bls_key)
                || (self.local_in_active_committee() && self.peers.is_committee_member(&bls_key))
        })
    }

    /// Whether `peer_id` is a committee member this node has no reason to dial: this node is in
    /// neither the current nor the next committee, and the peer's network identity belongs to a
    /// member of a tracked committee slot (previous, current or next) that the operator did not
    /// list as a trusted, bootstrap, explicit or launch peer.
    ///
    /// Validators commonly admit only each other and listed nodes, so such a dial from a public
    /// node is dropped at their firewall, at a cost to both sides (#1910). A member's identity
    /// is known from its cached record; one this node has never resolved is not recognised. A
    /// node with no peers still reaches the committee through the dials the node makes at each
    /// epoch start, which are its own requests and not held.
    fn is_unlisted_validator(&self, peer_id: &PeerId) -> bool {
        !self.local_in_active_committee()
            && self.peers.bls_for_peer(peer_id).is_some_and(|bls_key| {
                self.peers.is_committee_member(&bls_key)
                    && !self.pinned_peers.contains(&bls_key)
                    && !self.admission_operator_peers.contains_key(&bls_key)
            })
    }

    /// Hold `peer_id` in the dial back-off, from now (#1910).
    pub(super) fn back_off_dials(&mut self, peer_id: PeerId) {
        debug!(target: "peer-manager", ?peer_id, "dial back-off");
        self.dial_backoff.insert(peer_id);
    }

    /// A connection to `peer_id` was established, in either direction: the peer is reachable, so
    /// its dial back-off ends. A connection this node opened that closes at once puts it back
    /// ([`Self::record_peer_disconnected`]).
    pub(super) fn record_peer_connected(&mut self, peer_id: &PeerId) {
        self.dial_backoff.remove(peer_id);
    }

    /// Note that this node established an outbound connection to `peer_id`, unless one is already
    /// open, so a close within [`FRESH_CONNECTION_WINDOW`] can back the peer off.
    pub(super) fn record_outbound_established(&mut self, peer_id: PeerId) {
        self.outbound_established.entry(peer_id).or_insert_with(Instant::now);
    }

    /// The last connection to `peer_id` closed: back the peer off when the connection this node
    /// opened to it lasted less than [`FRESH_CONNECTION_WINDOW`].
    pub(super) fn record_peer_disconnected(&mut self, peer_id: PeerId) {
        if self
            .outbound_established
            .remove(&peer_id)
            .is_some_and(|established| established.elapsed() < FRESH_CONNECTION_WINDOW)
        {
            self.back_off_dials(peer_id);
        }
    }

    /// Process newly discovered peers for potential dial attempts.
    ///
    /// Only eligible peers are stored for dialing during heartbeat. The set is bounded to
    /// `max_discovery_peers` at insert time, so the bound holds within a heartbeat window
    /// instead of relying on the next heartbeat to prune overshoot (issue #1252). The bound is
    /// enforced by merging the newcomers and then randomly evicting down to the cap, never by
    /// rejecting newcomers: a first-come cap would let whoever fills the set first (or an
    /// attacker feeding eligible-but-unreachable ids) own the pool and starve fresh kad
    /// results, while random eviction over the union keeps the pool rotating exactly like the
    /// heartbeat prune it mirrors. [`Self::process_peer_exchange`] stays fill-to-spare-capacity
    /// only, which keeps kad-discovered peers prioritized over exchange peers.
    pub(crate) fn process_peers_for_discovery(&mut self, mut peers: Vec<PeerInfo>) {
        let scope = self.admission_dial_scope();
        peers.retain(|peer| self.eligible_for_discovery(peer, scope.as_ref()));
        trace!(target: "peer-manager", ?peers, "adding eligible peers to discovery map");
        self.discovery_peers.extend(peers.into_iter().map(|info| (info.peer_id, info.addrs)));

        // sample down to the cap over old and new entries alike
        let max_discovery_peers = self.config.max_discovery_peers();
        let excess = self.discovery_peers.len().saturating_sub(max_discovery_peers);
        if excess > 0 {
            let mut rng = rand::rng();
            let to_remove: Vec<PeerId> =
                self.discovery_peers.keys().copied().choose_multiple(&mut rng, excess);
            to_remove.into_iter().for_each(|peer| {
                self.discovery_peers.remove(&peer);
            });
        }
    }

    /// Check peer counts and initiate dial attempts to maintain connection targets.
    fn discovery_heartbeat(&mut self) {
        // take discovery peers and filter ineligble peers
        let mut discovery_peers = std::mem::take(&mut self.discovery_peers);
        let scope = self.admission_dial_scope();
        discovery_peers.retain(|peer_id, addrs| {
            let peer_info = PeerInfo { peer_id: *peer_id, addrs: addrs.clone() };
            self.eligible_for_discovery(&peer_info, scope.as_ref())
        });

        // calculate dial attempts needed for target connection limits
        let connected_or_dialing = self.connected_or_dialing_peers().len();
        let peers_needed = self.config.target_num_peers.saturating_sub(connected_or_dialing);

        // used for random selections
        let mut rng = rand::rng();

        // initiate dial attempts
        if peers_needed > 0 {
            // randomly select peers to dial
            let to_dial: Vec<(PeerId, Vec<Multiaddr>)> = discovery_peers
                .iter()
                .map(|(id, addrs)| (*id, addrs.clone()))
                .choose_multiple(&mut rng, peers_needed);

            // remove from discovery and dial discovery candidate
            for (peer, addrs) in to_dial {
                debug!(target: "peer-manager", ?peer, "dialing peer for discovery");
                discovery_peers.remove(&peer);
                self.dial_peer(peer, addrs, None);
            }
        }

        // manage target discovery peer counts
        let max_discovery_peers = self.config.max_discovery_peers();
        let current_count = discovery_peers.len();
        if current_count > max_discovery_peers {
            debug!(target: "peer-manager", "pruning discovery peers");
            // prune excess
            let excess = current_count - max_discovery_peers;
            let to_remove: Vec<PeerId> =
                discovery_peers.keys().copied().choose_multiple(&mut rng, excess);
            for peer in to_remove {
                discovery_peers.remove(&peer);
            }

            debug!(
                target: "peer-manager",
                pruned = excess,
                remaining = discovery_peers.len(),
                "pruned excess discovery peers"
            );
        } else if current_count < max_discovery_peers && scope.is_none() {
            // emit discovery event to find closest peers. Under effective Closed most peers a
            // random lookup meets are outside the admitted set, so most of its dials would be
            // refused, each one counted as a denial. The admitted peers are reached without it:
            // the committee dials at each epoch start, and the dials the members' vote,
            // certificate and batch traffic starts to a member that is not connected (#1910)
            debug!(target: "peer-manager", "discovery peers low");
            self.events.push_back(PeerEvent::Discovery);
        }

        // store discovery peers
        self.discovery_peers = discovery_peers;
    }

    /// Update a peer's status in the routing table.
    pub(crate) fn update_routing_for_peer(&mut self, peer_id: &PeerId, routable: bool) {
        self.peers.update_routing_for_peer(peer_id, routable);
    }
}
