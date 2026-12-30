//! Forward transactions accepted by a non-committee ("observer") worker to the committee.
//!
//! Instead of pushing raw transaction bytes over the libp2p worker protocol, an observer
//! forwards each transaction to the JSON-RPC endpoint the owning validator advertised on its
//! worker record (issue #804), so the submitter gets the same RPC experience they would get
//! talking to a validator directly. Routing mirrors [`submit_txn_if_mine`]: a transaction is
//! sent to the validator whose committee slot owns the sender, so all transactions from one
//! account reach their owning validator first and nonce ordering is preserved. A validator that has
//! not advertised an endpoint (or is momentarily unreachable) is skipped in favor of one that
//! has. The fallback order rotates per node and per forward (issue #1173), so redirected
//! traffic spreads across the committee instead of concentrating on the lowest-keyed
//! validator.
//!
//! Five properties worth knowing at this boundary:
//!
//! - Transport security is whatever the validator advertised. Endpoint validation accepts both `https://`
//!   and plain `http://` URLs, and the forwarder adds no encryption of its own, so a plain-HTTP
//!   advertisement carries the signed raw transaction bytes in cleartext, readable by any on-path
//!   observer. (The bytes are already-signed transactions destined for a public mempool, so
//!   confidentiality is limited to submission timing, not contents.)
//! - A considered rejection stops the fallback chain only once a second validator confirms it. If a
//!   validator's RPC rejects the transaction itself (bad nonce, invalid, wrong fork), honest
//!   validators would all repeat the rejection - they share consensus state - but the sender
//!   routing above makes one validator the sole gatekeeper for its accounts, so a single fabricated
//!   rejection must not be able to censor an account (issue #1167): the first rejection is held as
//!   advisory, and a later delivery both overrides it and is surfaced as a byzantine signal
//!   ([`ForwarderMetrics::record_rejection_overridden`]). Endpoint-local failures (timeout,
//!   transport error, full pool, internal error, a refusal tied to one validator's own pool
//!   contents or admission config, an inactive worker) fall through to the next advertised
//!   validator, and "already known" counts as accepted. A lone rejection is no verdict when another
//!   validator answered that it could not judge the transaction (a full pool, an internal error, an
//!   inactive worker, an endpoint over a limit): that validator might have accepted, so the
//!   transaction returns to the pool, up to [`MAX_UNCONFIRMED_REQUEUES`] times before the rejection
//!   is final. A node-local refusal is a judgment its validator would repeat, so it leaves a lone
//!   rejection standing. The first acceptance ends this walk. The observer retains the signed
//!   transaction and watches canonical inclusion: after three newer consensus outputs omit it, the
//!   pool makes a retry to a different validator eligible (issue #1366). Accepting validators are
//!   remembered across retries. Retention uses the pool's count and byte limits and expires after
//!   [`FORWARD_PENDING_LIFETIME`]. Inclusion still depends on a reachable honest validator and
//!   protocol progress; an acknowledgement alone cannot establish it.
//! - The dial target is chosen by a committee member, not by this node. The endpoint arrives inside
//!   a BLS-signed node record, so an arbitrary network peer cannot inject one, but a committee
//!   member can still advertise any host it likes and every observer will dial it unattended.
//!   [`ForwardTargetPolicy`] therefore refuses non-public hosts at the dial site by default, so a
//!   committee member cannot aim an observer's outbound HTTP at hosts inside that observer's own
//!   perimeter (issue #1092).
//! - Delivery feeds back into admission and the pool (issue #1145). Admission counts an endpoint as
//!   usable the moment its URL resolves, because the lazy HTTP client never dials until the first
//!   send. Two signals close the gap that leaves: an endpoint that fails at the connection level is
//!   demoted from admission for [`UNREACHABLE_COOLDOWN`] at the failure itself (a later delivery
//!   through the same endpoint lifts the demotion), so later batches are refused (and stay in the
//!   caller's pool) instead of being admitted against a dead endpoint; and a transaction that got
//!   no verdict is returned to the worker's own pool, so the batch builder repackages it instead of
//!   losing it.
//! - An endpoint over a limit is not a dead one. HTTP 429 and 503 are what a gateway in front of a
//!   validator answers while it is over a rate limit or a capacity limit, some of which every
//!   client of that gateway shares, so other clients' traffic can cause them. Such an endpoint is
//!   paused ([`BUSY_PAUSE`], growing to [`BUSY_PAUSE_CAP`], or the longer `Retry-After` it sends)
//!   rather than demoted, and while it is paused it still counts as a validator that could not
//!   judge the transaction.
//!
//! [`submit_txn_if_mine`]: tn_types::BatchValidation::submit_txn_if_mine

use crate::{
    metrics::{ForwardDropReason, ForwarderMetrics},
    recover_raw_transaction,
    txn_pool::Requeued,
    WorkerTxPool,
};
use alloy::{
    primitives::keccak256,
    providers::{Provider as _, RootProvider},
    rpc::{
        client::RpcClient,
        json_rpc::{RequestPacket, ResponsePacket},
    },
    transports::{
        http::Client, utils::guess_local_url, RpcError, TransportError, TransportErrorKind,
        TransportFut, TransportResult,
    },
};
use futures::{future::OptionFuture, StreamExt};
use rand::{seq::SliceRandom as _, Rng};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    net::{Ipv4Addr, Ipv6Addr},
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};
use tn_types::{BlsPublicKey, RpcInfo, TaskSpawner, TxnForwarder, WorkerId};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{timeout, Instant},
};
use tracing::{debug, info, warn};
use url::{Host, Url};

/// Bounds a single validator's `eth_sendRawTransaction` round-trip so one unresponsive endpoint
/// cannot stall the fallback chain; on timeout the forward tries the next validator.
const FORWARD_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Bounds the total time spent forwarding one transaction across all its fallback validators, so a
/// whole unresponsive committee cannot make a single transaction cost `committee_size` back-to-back
/// [`FORWARD_SEND_TIMEOUT`]s. When it elapses the walk preserves any received verdict and the next
/// transaction proceeds.
const FORWARD_TX_BUDGET: Duration = Duration::from_secs(15);

/// Bounds the wall time one spawned forward spends working through its batch, so a task's
/// lifetime is a constant rather than a function of `transactions.len()`.
///
/// [`FORWARD_TX_BUDGET`] bounds one transaction, which on its own is not a bound on the task: a
/// full batch against an unresponsive committee costs `transactions.len()` budgets back to
/// back, which for a gas-full batch of roughly 1,400 transfers is close to six hours with the
/// batch's bytes pinned throughout. This is the per-task ceiling that makes that worst case a
/// constant. It also caps each transaction's own budget once less than one remains (see
/// [`next_txn_budget`]), so a task cannot overrun it by a trailing [`FORWARD_TX_BUDGET`].
///
/// Sized to clear a healthy full batch with room to spare rather than to be tight: the forward
/// loop is sequential, so a gas-full batch at a few tens of milliseconds per transaction is
/// already tens of seconds of legitimate work. Transactions still unforwarded when it elapses
/// return to the pool; retained state also recovers interrupted tasks within its overall lifetime.
pub(crate) const FORWARD_BATCH_BUDGET: Duration = Duration::from_secs(120);

/// Retain at most one initial batch budget plus one further budget for inclusion-aware retries.
/// Acknowledgements and retries cannot refresh this lifetime.
pub(crate) const FORWARD_PENDING_LIFETIME: Duration = FORWARD_BATCH_BUDGET.saturating_mul(2);

/// Bounds how many `forward-txns` tasks may be alive at once across every clone of one
/// forwarder.
///
/// A batch that arrives with every permit taken is dropped rather than queued: awaiting a permit
/// would move the unboundedness from live tasks into pending callers instead of removing it, and
/// shedding at the door is strictly better than shedding by OOM. Dropping is already this path's
/// failure mode when no endpoint is usable, and forwarding is documented as best-effort by its
/// only caller.
///
/// Sized against what one permit can pin. A sealed batch is capped at `max_batch_size()`
/// (1,000,000 bytes), so a full complement of forwards holds on the order of 64 MB of
/// transaction bytes, each for at most [`FORWARD_BATCH_BUDGET`]. It is not smaller because a
/// healthy forward is not instantaneous: the task walks its batch one transaction at a time, so
/// a gas-full batch occupies its permit for seconds even when every endpoint answers promptly,
/// and a tighter cap would shed batches an unstressed node could have delivered.
const MAX_CONCURRENT_FORWARDS: usize = 64;

/// Bounds how many bytes of one validator RPC response body the forwarder will buffer.
///
/// The dial target is chosen by a committee member (issue #1092), so the response is as
/// remote-controlled as the endpoint: alloy's stock HTTP transport buffers the entire body
/// before parsing, on success and error statuses alike, and [`FORWARD_SEND_TIMEOUT`] bounds
/// only how long that read may take, not how much it may hold (issue #1275). A
/// `send_raw_transaction` verdict is a few hundred bytes, so 64 KiB is orders of magnitude of
/// headroom, and with every permit taken the response buffers hold at most
/// [`MAX_CONCURRENT_FORWARDS`] x 64 KiB = 4 MiB instead of whatever a byzantine endpoint
/// cares to stream inside the timeout.
const MAX_FORWARD_RESPONSE_BYTES: usize = 64 * 1024;

/// Bounds how many bytes of remote-controlled text a [`Disposition`] reason may carry.
///
/// Reasons reach `warn!` logs (a confirmed rejection and a rejection override both print them
/// under the default filter) and the held-rejection mirror that lives for the rest of a walk,
/// so an unclamped reason turns each forwarded transaction into a log write and a retained
/// allocation of the remote server's choosing (issue #1275). Clamped once, at classification,
/// so every sink downstream inherits the bound. 256 bytes keeps every legitimate reth
/// rejection message intact.
const MAX_REASON_BYTES: usize = 256;

/// The JSON-RPC code reth answers a full pool with (`RpcPoolError::TxPoolOverflow`, with
/// [`POOL_FULL_MESSAGE`]). Reth also uses it as its catch-all for invalid-transaction variants
/// with no code of their own (for example insufficient funds). The forward falls through to the
/// next advertised validator on any answer under this code: retrying a deterministic verdict
/// caught in the mix costs at most one bounded pass over the committee, while stopping on a full
/// pool would drop a transaction another validator may still accept.
const POOL_FULL_RPC_CODE: i64 = -32003;

/// The message of reth's full-pool answer under [`POOL_FULL_RPC_CODE`]. Only this `-32003`
/// answer says the validator had no room to judge the transaction; the catch-all verdicts under
/// the same code are judgments every validator repeats.
const POOL_FULL_MESSAGE: &str = "txpool is full";

/// The JSON-RPC code of an internal or IO error. The validator could not judge the transaction,
/// so the forward falls through to the next advertised validator.
const INTERNAL_ERROR_RPC_CODE: i64 = -32603;

/// How many walks of one transaction may end on an unconfirmed lone rejection
/// ([`ForwardOutcome::Unconfirmed`]) and return it to the pool. The next such walk makes the
/// rejection final, so a validator that keeps rejecting while the others keep answering that
/// they could not judge the transaction does not cycle it through the pool without end. The
/// count lives on the transaction's retained entry ([`PendingForwards`]), whose lifetime and
/// count bounds cap its memory. An entry that expires first takes its count with it, so a loop
/// slower than this many walks per [`FORWARD_PENDING_LIFETIME`] (one walk per 30 s) is only held
/// to that rate; a pass costs about one batch delay plus [`REQUEUE_GRACE`], far less.
///
/// [`PendingForwards`]: crate::forward_pending::PendingForwards
const MAX_UNCONFIRMED_REQUEUES: u8 = 8;

/// Substring of reth's `eth_sendRawTransaction` error message when the transaction is already in a
/// validator's pool (`code -32000`). Treated as a successful delivery, not a failure to retry.
const ALREADY_KNOWN_MESSAGE: &str = "already known";

/// How long an endpoint that failed at the connection level (send timeout, or a transport error
/// with no server response) is held out of admission. An HTTP error status counts as such a
/// failure, except 429 and 503, which only pause the endpoint ([`BUSY_PAUSE`]).
///
/// Admission ([`TxnForwarder::forward_txns`]) counts an endpoint as usable the moment its URL
/// resolves, because the lazy HTTP client never dials until the first send. This cooldown is the
/// delivery signal that closes that gap (issue #1145): once a send proves the endpoint dead, later
/// batches are refused (and therefore stay in the caller's pool) instead of being admitted
/// against it, until the cooldown elapses and one batch probes it again.
///
/// Sized against the two failure directions. Shorter would re-probe a dead endpoint more often,
/// and each probe batch pays real send timeouts before its transactions are requeued; longer
/// would keep refusing admission after an endpoint recovers, delaying delivery that could
/// succeed. Thirty seconds is a few tens of batch delays (default 1s): a brief endpoint blip
/// costs one cooldown of pooled (not lost) transactions, while a dead endpoint is probed at a
/// rate the forward budget absorbs without stacking tasks.
const UNREACHABLE_COOLDOWN: Duration = Duration::from_secs(30);

/// How long an endpoint that answers HTTP 429 or 503 is paused at first: it is sent nothing, and
/// each walk that would have asked it counts it as a validator that could not judge the
/// transaction ([`Disposition::Unjudged`]).
///
/// The endpoint answered, so it is alive and costs no send timeout, which is what
/// [`UNREACHABLE_COOLDOWN`] is sized for. A rate or capacity limit usually frees up within a
/// second, and one second is what the worker gateway asks for when it is over its capacity
/// (`Retry-After: 1`). There is still a pause, because without one every transaction of every
/// batch would be sent to an endpoint that has just said it is over its limit.
const BUSY_PAUSE: Duration = Duration::from_secs(1);

/// The longest pause for an endpoint that keeps answering HTTP 429 or 503. Each busy answer after
/// a pause doubles the next one up to this cap, and any other answer after a pause ends the series.
///
/// Kept well under the time a lone rejection is requeued for ([`MAX_UNCONFIRMED_REQUEUES`] walks,
/// each at least [`REQUEUE_GRACE`] after the one before), so that an endpoint which recovers is
/// found out in that time. A longer pause could outlast every one of those walks, and the single
/// rejecting validator would decide after all. That can still happen when each of those walks finds
/// the endpoint skipped: every walk that skips it counts, and a batch that met it busy once skips
/// it to the batch's end ([`SkippedEndpoints`]).
const BUSY_PAUSE_CAP: Duration = Duration::from_secs(4);

/// The longest pause an endpoint can ask for with the `Retry-After` header of its HTTP 429 or 503
/// answer. A header that asks for less than the pause it would get anyway changes nothing.
///
/// A rate limiter in front of a validator may refuse for longer than [`BUSY_PAUSE_CAP`], and may
/// count each refused request against its client, so asking again sooner gains nothing. Such an
/// endpoint can outlast the walks of a lone rejection, as it would if it were asked and refused on
/// each of them. The header is the endpoint's own choice, so it holds the endpoint out no longer
/// than a failed send does.
const RETRY_AFTER_CAP: Duration = UNREACHABLE_COOLDOWN;

/// How long a forward task waits after its start before its first requeue.
///
/// Admission returns to the batch builder synchronously, but the prune that marks this batch's
/// transactions as mined runs on the builder loop concurrently with this task. A requeue that
/// lands before that prune hands the transactions straight back to it and loses them. One
/// second is orders of magnitude above the channel hops the prune path spends, and one batch
/// cadence, so it costs the recovery nothing observable while closing the race.
pub(crate) const REQUEUE_GRACE: Duration = Duration::from_secs(1);

/// The JSON-RPC code reth answers with for both chain-wide verdicts and the node-local refusals
/// in [`NODE_LOCAL_MESSAGES`] (`EthRpcErrorCode::InvalidInput`). The message carve-out is scoped
/// to this code so a matching substring under any other code keeps its terminal meaning.
const INVALID_INPUT_RPC_CODE: i64 = -32000;

/// Substrings of `eth_sendRawTransaction` error messages (code `-32000`) that describe one
/// validator's pool contents or one operator's admission config rather than a verdict on the
/// transaction itself. Reth maps almost every pool refusal to `-32000`, the same code it uses for
/// chain-wide verdicts, so the code axis cannot make this split; the message can. The forward
/// tries the next advertised validator on these, since a validator with different pool contents
/// or config may accept the same bytes. The refusing validator did judge the transaction, and
/// would refuse it again, so its answer leaves a lone rejection standing.
const NODE_LOCAL_MESSAGES: [&str; 4] = [
    // `RpcPoolError::Underpriced`: priced below that operator's `--txpool.minimal-protocol-fee`.
    "transaction underpriced",
    // `RpcPoolError::ReplaceUnderpriced`: a same-nonce transaction already sits in that
    // validator's pool and the fee bump is below its `--txpool.pricebump`. Subsumed by the
    // entry above under `contains`, pinned separately so a reth rewording of one message
    // cannot silently drop coverage of the other.
    "replacement transaction underpriced",
    // `RpcPoolError::ExceedsFeeCap`: the fee is above that node's `--rpc.txfeecap`.
    "exceeds the configured cap",
    // `RpcPoolError::AddressAlreadyReserved`: blob-vs-regular sender exclusivity against that
    // validator's current pool contents.
    "address already reserved",
];

/// Substrings of the `-32000` refusals TN's worker admission answers while the worker lane
/// serving the endpoint is inactive. The validator could not judge the transaction, and another
/// validator's lane may accept it, so the forward tries the next advertised validator.
const INACTIVE_WORKER_MESSAGES: [&str; 2] = [
    // `WorkerRpcAdmission::ensure_active`: that validator removed the worker lane serving this
    // endpoint, so the lane takes no submissions while another validator's lane may.
    "worker is inactive",
    // `rpc_fee_cap::inactive_worker_error`: the same lane state, seen through the epoch's
    // worker slot before the lane's admission gate closes.
    "worker is no longer active",
];

/// Whether the forwarder may dial an advertised endpoint whose host is not a public internet
/// address.
///
/// The endpoint is chosen by a committee member and dialed by an unattended observer process, so
/// an unconstrained target lets a committee member direct an observer's outbound HTTP at hosts
/// only that observer can reach. Production deployments run [`Self::PublicOnly`]; single-host and
/// docker-compose deployments, where validators legitimately advertise `127.0.0.1`, opt in to
/// [`Self::AllowPrivate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForwardTargetPolicy {
    /// Dial only hosts that could be a public internet peer. Refuses loopback, private-use,
    /// link-local, unique-local, shared-address-space, unspecified and non-unicast literals, and
    /// the reserved `localhost`/`.local` names. This is the default.
    PublicOnly,
    /// Dial whatever a committee member advertised, including addresses inside this node's own
    /// network. Only appropriate where every committee member is under the same operator.
    AllowPrivate,
}

impl ForwardTargetPolicy {
    /// Build the policy from the operator's `allow_private_forward_targets` setting, which is
    /// `false` (that is, [`Self::PublicOnly`]) unless the operator sets it.
    pub fn from_allow_private(allow_private: bool) -> Self {
        if allow_private {
            Self::AllowPrivate
        } else {
            Self::PublicOnly
        }
    }

    /// Decide whether `url` may be dialed under this policy.
    fn check(&self, url: &Url) -> Result<(), RefusedTarget> {
        match self {
            Self::AllowPrivate => Ok(()),
            Self::PublicOnly => check_public_host(url),
        }
    }
}

/// Why [`ForwardTargetPolicy::PublicOnly`] refused an advertised endpoint as a dial target.
///
/// Carried instead of a message string so the refusal reason is a closed set the log line and the
/// tests agree on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefusedTarget {
    /// The URL has no host component at all, so there is nothing to dial.
    MissingHost,
    /// Loopback: `127.0.0.0/8`, `::1`, or a name reserved to loopback by RFC 6761 (`localhost`,
    /// `*.localhost`).
    Loopback,
    /// RFC 1918 private-use: `10/8`, `172.16/12`, `192.168/16`.
    PrivateUse,
    /// Link-local: RFC 3927 `169.254.0.0/16` (which carries cloud instance metadata), RFC 4291
    /// `fe80::/10`, or an RFC 6762 multicast-DNS name (`*.local`).
    LinkLocal,
    /// RFC 4193 unique-local: `fc00::/7`.
    UniqueLocal,
    /// RFC 6598 shared address space: `100.64.0.0/10`, used for carrier-grade NAT and by several
    /// container networks.
    SharedAddressSpace,
    /// "This network": `0.0.0.0/8` (RFC 1122) or the unspecified address `::`.
    Unspecified,
    /// Multicast, broadcast or reserved: never a valid unicast dial target.
    NotUnicast,
}

impl std::fmt::Display for RefusedTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MissingHost => "no host",
            Self::Loopback => "loopback",
            Self::PrivateUse => "private-use (RFC 1918)",
            Self::LinkLocal => "link-local",
            Self::UniqueLocal => "unique-local (RFC 4193)",
            Self::SharedAddressSpace => "shared address space (RFC 6598)",
            Self::Unspecified => "unspecified",
            Self::NotUnicast => "not a unicast address",
        })
    }
}

/// Refuse `url` unless its host could be a public internet peer.
///
/// This is a literal check on the host as written: it never resolves DNS, so it costs nothing on
/// the cache-miss path and cannot be steered by a resolver the advertiser controls. The cost is
/// that a hostname resolving to a private address still passes, which is why the two reserved
/// name suffixes that are *defined* to be local ([`RefusedTarget::Loopback`] for `localhost`,
/// [`RefusedTarget::LinkLocal`] for `.local`) are refused by name. Refusing an arbitrary hostname
/// that merely happens to resolve inside the perimeter needs resolution plus address pinning in
/// the connector (otherwise a rebinding resolver defeats it) and is tracked separately.
///
/// URL host parsing normalizes the alternative IPv4 spellings (`http://2130706433/`,
/// `http://0177.0.0.1/`) into [`Host::Ipv4`] before this sees them, so those reach the same
/// predicate as dotted-quad.
fn check_public_host(url: &Url) -> Result<(), RefusedTarget> {
    url.host().ok_or(RefusedTarget::MissingHost).and_then(|host| match host {
        Host::Ipv4(addr) => check_public_ipv4(addr),
        Host::Ipv6(addr) => check_public_ipv6(addr),
        Host::Domain(name) => check_public_domain(name),
    })
}

/// Refuse an IPv4 literal that is not globally reachable.
fn check_public_ipv4(addr: Ipv4Addr) -> Result<(), RefusedTarget> {
    let [first, second, _, _] = addr.octets();
    if addr.is_loopback() {
        Err(RefusedTarget::Loopback)
    } else if addr.is_private() {
        Err(RefusedTarget::PrivateUse)
    } else if addr.is_link_local() {
        Err(RefusedTarget::LinkLocal)
    } else if first == 0 {
        // 0.0.0.0/8 "this network"; `is_unspecified` covers only 0.0.0.0 itself.
        Err(RefusedTarget::Unspecified)
    } else if first == 100 && (64..128).contains(&second) {
        // 100.64.0.0/10.
        Err(RefusedTarget::SharedAddressSpace)
    } else if first >= 224 {
        // 224.0.0.0/4 multicast, 240.0.0.0/4 reserved, and 255.255.255.255 broadcast.
        Err(RefusedTarget::NotUnicast)
    } else {
        Ok(())
    }
}

/// Refuse an IPv6 literal that is not globally reachable.
///
/// The IPv6-specific blocks are checked before the embedded-IPv4 fallback so `::1` is reported as
/// loopback rather than as the `0.0.0.1` it maps to. The fallback itself is what closes the
/// `http://[::ffff:127.0.0.1]/` spelling of a loopback address, which no IPv6 predicate catches.
fn check_public_ipv6(addr: Ipv6Addr) -> Result<(), RefusedTarget> {
    let [first, ..] = addr.segments();
    if addr.is_loopback() {
        Err(RefusedTarget::Loopback)
    } else if addr.is_unspecified() {
        Err(RefusedTarget::Unspecified)
    } else if first & 0xfe00 == 0xfc00 {
        // fc00::/7.
        Err(RefusedTarget::UniqueLocal)
    } else if first & 0xffc0 == 0xfe80 {
        // fe80::/10.
        Err(RefusedTarget::LinkLocal)
    } else if addr.is_multicast() {
        // ff00::/8.
        Err(RefusedTarget::NotUnicast)
    } else {
        embedded_ipv4(addr).map_or(Ok(()), check_public_ipv4)
    }
}

/// Extract the IPv4 address an IPv6 literal embeds, for the prefixes a translating gateway routes
/// back to that IPv4 destination.
///
/// Covers the two forms [`Ipv6Addr::to_ipv4`] recognizes, IPv4-compatible `::a.b.c.d` and
/// IPv4-mapped `::ffff:a.b.c.d`, plus two it does not:
///
/// - the RFC 6052 NAT64 well-known prefix `64:ff9b::/96`, which a NAT64 gateway translates to the
///   embedded address. This is the default egress path for IPv6-only cloud and container subnets,
///   so without it `http://[64:ff9b::a9fe:a9fe]/` reaches `169.254.169.254` on exactly the
///   deployments where `http://169.254.169.254/` is correctly refused.
/// - the RFC 3056 6to4 prefix `2002::/16`, which carries the IPv4 address in its next 32 bits.
///
/// RFC 6052 also allows network-specific prefixes at other lengths. Those use an operator's own
/// prefix and cannot be enumerated statically, so they are out of reach of a literal check; only
/// the well-known prefix is fixed enough to match.
fn embedded_ipv4(addr: Ipv6Addr) -> Option<Ipv4Addr> {
    let [first, second, third, fourth, fifth, sixth, seventh, eighth] = addr.segments();
    addr.to_ipv4().or_else(|| {
        ((first, second, third, fourth, fifth, sixth) == (0x0064, 0xff9b, 0, 0, 0, 0))
            .then(|| ipv4_from_segments(seventh, eighth))
            .or_else(|| (first == 0x2002).then(|| ipv4_from_segments(second, third)))
    })
}

/// Rebuild an IPv4 address from the two 16-bit segments that carry it inside an IPv6 literal.
fn ipv4_from_segments(high: u16, low: u16) -> Ipv4Addr {
    let [a, b] = high.to_be_bytes();
    let [c, d] = low.to_be_bytes();
    Ipv4Addr::new(a, b, c, d)
}

/// Refuse the two name suffixes that are reserved to resolve locally.
///
/// Every other hostname passes: see [`check_public_host`] for why resolution is out of scope here.
fn check_public_domain(name: &str) -> Result<(), RefusedTarget> {
    // The absolute form (`localhost.`) resolves identically to the relative one.
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    if name == "localhost" || name.ends_with(".localhost") {
        // RFC 6761 section 6.3: reserved, resolves to loopback.
        Err(RefusedTarget::Loopback)
    } else if name == "local" || name.ends_with(".local") {
        // RFC 6762: multicast DNS, resolves only on the local link.
        Err(RefusedTarget::LinkLocal)
    } else {
        Ok(())
    }
}

/// Per-endpoint state the forwarder keeps across batch seals, behind one lock.
#[derive(Default)]
struct EndpointCache {
    /// Latest observer snapshot, bounded by current committee membership.
    coverage: Option<SubmitCoverage>,
    /// HTTP providers cached per advertised endpoint so consecutive batch seals reuse the
    /// underlying connection pool instead of paying a fresh TCP+TLS handshake per validator
    /// per seal. Entries for endpoints that are no longer advertised are evicted on each
    /// forward, so the cache stays bounded by the current committee's advertisement set.
    providers: BTreeMap<String, RootProvider>,
    /// Endpoints already refused by [`ForwardTargetPolicy`], so the refusal is logged once per
    /// advertisement instead of once per batch seal. Evicted alongside `providers`, so a
    /// committee member that re-advertises a refused endpoint is logged again.
    ///
    /// Evicting is the deliberate side of the trade: it bounds this set by the current committee's
    /// advertisement set, at the cost of letting a member that toggles its advertisement re-arm
    /// the warning. Never evicting would silence that, but would let a member rotating through
    /// fresh URLs grow the set without bound, which is the worse failure for an unattended node.
    refused: BTreeSet<String>,
    /// Endpoints demoted after a connection-level send failure, keyed to the moment of
    /// demotion. A demoted endpoint is skipped by [`WorkerRpcForwarder::cached_providers`],
    /// and so does not count toward admission, until [`UNREACHABLE_COOLDOWN`] elapses or the
    /// endpoint leaves the advertisement set, whichever comes first. Bounded the same way as
    /// `providers`: entries for endpoints no longer advertised are evicted on each forward.
    unreachable: BTreeMap<String, Instant>,
    /// Endpoints whose last answer was HTTP 429 or 503, with the pause that answer started.
    /// Unlike an entry in `unreachable`, a paused endpoint stays in
    /// [`WorkerRpcForwarder::cached_providers`], so a walk counts it as a validator that could not
    /// judge the transaction. Shared by every forward task, so one busy answer holds them all
    /// back. An entry outlives its pause by [`FORWARD_SEND_TIMEOUT`], so a further busy answer
    /// extends the series and every send from before the pause ends while the entry is there. It
    /// is evicted then, or once the endpoint is no longer advertised.
    busy: BTreeMap<String, BusyPause>,
}

/// One endpoint's pause after an HTTP 429 or 503 answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BusyPause {
    /// When the endpoint may be asked again.
    until: Instant,
    /// The length of this pause, which the next one doubles.
    length: Duration,
}

/// Current committee coverage derived from the same providers admission uses.
struct SubmitCoverage {
    /// Configured worker swarm, never a peer or endpoint label.
    worker: WorkerId,
    /// Current members, including unresolved identities and missing advertisements.
    members: HashSet<BlsPublicKey>,
    /// Policy-admitted endpoints, grouped so each current member counts at most once.
    endpoints: BTreeMap<BlsPublicKey, BTreeSet<String>>,
}

impl EndpointCache {
    /// Publish member coverage after admission, demotion, or recovery changes.
    fn publish_coverage(&self) {
        self.coverage.iter().for_each(|coverage| {
            let usable = coverage
                .endpoints
                .iter()
                .filter(|(key, endpoints)| {
                    coverage.members.contains(key)
                        && endpoints.iter().any(|endpoint| {
                            self.providers.contains_key(endpoint)
                                && !self.unreachable.contains_key(endpoint)
                                && !self.is_paused(endpoint)
                        })
                })
                .count();
            let network = format!("worker-{}", coverage.worker);
            let count = |value| u32::try_from(value).map_or(f64::from(u32::MAX), f64::from);
            metrics::gauge!("tn_worker_submit_expected_members", "network" => network.clone())
                .set(count(coverage.members.len()));
            metrics::gauge!("tn_worker_submit_usable_members", "network" => network)
                .set(count(usable));
        });
    }

    /// Demote an endpoint in admission and coverage at the transport failure itself.
    fn demote_endpoint(&mut self, endpoint: &str) {
        self.unreachable.insert(endpoint.to_owned(), Instant::now());
        self.publish_coverage();
    }

    /// Lift a transport demotion in admission and coverage after a successful delivery.
    fn recover_endpoint(&mut self, endpoint: &str) {
        self.unreachable.remove(endpoint);
        self.publish_coverage();
    }

    /// Whether `endpoint` answered HTTP 429 or 503 and its pause has not passed yet.
    fn is_paused(&self, endpoint: &str) -> bool {
        self.busy.get(endpoint).is_some_and(|pause| Instant::now() < pause.until)
    }

    /// Whether a send to `endpoint` that began at `sent` was already under way when the endpoint's
    /// last pause began. Nothing is sent during a pause, so that is any send from before its end.
    ///
    /// How such a send ends says nothing about the endpoint after the pause, however late it does:
    /// a gateway at its capacity refuses at once and serves what it admitted later.
    fn sent_before_pause(&self, endpoint: &str, sent: Instant) -> bool {
        self.busy.get(endpoint).is_some_and(|pause| sent < pause.until)
    }

    /// Pause `endpoint` after an HTTP 429 or 503 answer to a send that began at `sent`: for
    /// [`BUSY_PAUSE`], or for twice its last pause, up to [`BUSY_PAUSE_CAP`], when it answered the
    /// same after that one. A `retry_after` that asks for longer is granted up to
    /// [`RETRY_AFTER_CAP`]. The answer to a send from before the last pause belongs to that pause
    /// and changes nothing ([`Self::sent_before_pause`]).
    fn pause_endpoint(&mut self, endpoint: &str, sent: Instant, retry_after: Option<Duration>) {
        if self.sent_before_pause(endpoint, sent) {
            return;
        }
        let own = self
            .busy
            .get(endpoint)
            .map_or(BUSY_PAUSE, |last| last.length.saturating_mul(2).min(BUSY_PAUSE_CAP));
        let length = retry_after.map_or(own, |asked| asked.min(RETRY_AFTER_CAP).max(own));
        self.busy.insert(endpoint.to_owned(), BusyPause { until: Instant::now() + length, length });
        ForwarderMetrics::record_endpoint_paused();
        self.publish_coverage();
    }

    /// End `endpoint`'s series of pauses after any answer that is not HTTP 429 or 503 to a send
    /// that began at `sent`, unless that was before the last pause ([`Self::sent_before_pause`]).
    fn resume_endpoint(&mut self, endpoint: &str, sent: Instant) {
        if !self.sent_before_pause(endpoint, sent) && self.busy.remove(endpoint).is_some() {
            self.publish_coverage();
        }
    }
}

/// Forwards observer transactions to validators over their advertised JSON-RPC endpoints.
#[derive(Clone)]
pub struct WorkerRpcForwarder {
    /// Spawner used to run the (best-effort, non-blocking) forward on a background task.
    task_spawner: TaskSpawner,
    /// Which advertised hosts this node is willing to dial.
    policy: ForwardTargetPolicy,
    /// Providers and refusals for the currently advertised endpoints.
    cache: Arc<Mutex<EndpointCache>>,
    /// Admission control for the background forwards: one permit per live `forward-txns` task,
    /// [`MAX_CONCURRENT_FORWARDS`] of them.
    ///
    /// Shared through the `Arc` by every clone of this forwarder, which is what makes the cap
    /// node-wide rather than per-clone. A permit is taken before the spawn and moved into the
    /// task, so capacity comes back when a forward actually finishes.
    forwards_in_flight: Arc<Semaphore>,
    /// The worker's own transaction pool, which retains admitted forwards until inclusion or
    /// expiry and requeues eligible retries. The batch builder prunes a batch's transactions as
    /// mined the moment the batch is admitted, so an admitted-then-undelivered transaction is
    /// otherwise in no pool and no table. `None` disables retention and requeueing for isolated
    /// transport tests; the production constructor always supplies the worker's pool.
    requeue_pool: Option<WorkerTxPool>,
}

impl std::fmt::Debug for WorkerRpcForwarder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WorkerRpcForwarder")
    }
}

impl WorkerRpcForwarder {
    /// Refresh observer coverage using an atomic network membership/advertisement snapshot.
    /// Learned records retain the existing committee-window lifetime. Usability additionally
    /// requires this consumer's URL policy and demotion checks, without probing remote servers.
    /// `advertisements` supplies the complete consumer set; `rpcs` supplies fresh candidates.
    pub fn observe_submit_coverage(
        &self,
        worker: WorkerId,
        members: &HashSet<BlsPublicKey>,
        rpcs: &[(BlsPublicKey, RpcInfo)],
        advertisements: &[(BlsPublicKey, RpcInfo)],
    ) {
        let current_rpcs: Vec<_> =
            rpcs.iter().filter(|(key, _)| members.contains(key)).cloned().collect();
        let current_advertisements: Vec<_> =
            advertisements.iter().filter(|(key, _)| members.contains(key)).cloned().collect();
        // Preserve the exact advertisement lifecycle used by forwarding. A record becoming
        // ineligible for coverage must not erase an endpoint's admission cooldown.
        let _ = self.cached_providers(&current_advertisements);
        let mut cache = self.cache.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.coverage = Some(SubmitCoverage {
            worker,
            members: members.clone(),
            endpoints: current_rpcs
                .iter()
                .filter_map(|(key, rpc)| {
                    let endpoint = rpc.http.to_string();
                    cache.providers.contains_key(&endpoint).then_some((*key, endpoint))
                })
                .fold(BTreeMap::<_, BTreeSet<_>>::new(), |mut endpoints, (key, endpoint)| {
                    endpoints.entry(key).or_default().insert(endpoint);
                    endpoints
                }),
        });
        cache.publish_coverage();
        let observed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |time| time.as_secs_f64());
        metrics::gauge!("tn_worker_submit_observed_timestamp_seconds", "network" => format!("worker-{worker}"))
            .set(observed);
    }

    /// Mark an unavailable observation conservatively, including startup and shutdown.
    pub fn clear_submit_coverage(&self, worker: WorkerId) {
        let mut cache = self.cache.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.coverage = None;
        let network = format!("worker-{worker}");
        metrics::gauge!("tn_worker_submit_expected_members", "network" => network.clone()).set(0.0);
        metrics::gauge!("tn_worker_submit_usable_members", "network" => network.clone()).set(0.0);
        metrics::gauge!("tn_worker_submit_observed_timestamp_seconds", "network" => network)
            .set(0.0);
    }
    /// Set the inclusion window for this worker's retained transactions. The default is three
    /// executed consensus outputs. A zero-output speculative retransmission cannot be configured.
    pub fn with_retry_outputs(self, outputs: NonZeroU64) -> Self {
        self.requeue_pool.as_ref().into_iter().for_each(|pool| {
            pool.pending_forwards().set_retry_outputs(outputs);
        });
        self
    }

    /// Create a new forwarder that runs forwards on `task_spawner` and dials only the advertised
    /// hosts `policy` admits. `requeue_pool` is the worker's own transaction pool, where a
    /// forward task retains transactions for inclusion monitoring and returns eligible retries.
    /// `None` disables retention in isolated transport tests.
    ///
    /// Registering the forwarder's counters here means a node that never sheds still exports
    /// them from start, so an absent series stays distinguishable from a broken exporter.
    pub fn new(
        task_spawner: TaskSpawner,
        policy: ForwardTargetPolicy,
        requeue_pool: Option<WorkerTxPool>,
    ) -> Self {
        ForwarderMetrics::init();
        Self {
            task_spawner,
            policy,
            cache: Arc::new(Mutex::new(EndpointCache::default())),
            forwards_in_flight: Arc::new(Semaphore::new(MAX_CONCURRENT_FORWARDS)),
            requeue_pool,
        }
    }

    /// Resolve the advertised endpoints to providers, reusing cached ones where the endpoint
    /// is unchanged. An endpoint the policy refuses, or a malformed URL, is dropped here so the
    /// per-transaction loop only sees usable endpoints. The endpoint string is reparsed into the
    /// exact URL type the provider expects. `RootProvider` needs no fillers: the transactions are
    /// already signed raw bytes, and `send_raw_transaction` submits them as-is.
    ///
    /// The policy is applied on the cache-miss path only, which is where the dial target is turned
    /// into a live provider: a refused endpoint is never inserted, so it can never be served from
    /// the cache on a later seal.
    fn cached_providers(
        &self,
        validator_rpcs: &[(BlsPublicKey, RpcInfo)],
    ) -> BTreeMap<BlsPublicKey, (String, RootProvider)> {
        let mut cache = self.cache.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let advertised: BTreeSet<String> =
            validator_rpcs.iter().map(|(_, rpc)| rpc.http.to_string()).collect();
        cache.providers.retain(|url, _| advertised.contains(url));
        cache.refused.retain(|url| advertised.contains(url));
        // A demotion expires two ways: its cooldown elapses, or the endpoint leaves the
        // advertisement set (the same bound that keeps `providers` finite).
        cache.unreachable.retain(|url, demoted| {
            advertised.contains(url) && demoted.elapsed() < UNREACHABLE_COOLDOWN
        });
        cache.busy.retain(|url, pause| {
            advertised.contains(url) && pause.until.elapsed() < FORWARD_SEND_TIMEOUT
        });
        let providers = validator_rpcs
            .iter()
            .filter_map(|(key, rpc)| {
                let url = rpc.http.to_string();
                // A demoted endpoint sits out admission entirely: it is neither served from
                // the provider cache nor re-created, so a committee whose only advertised
                // endpoint just proved unreachable refuses the next batch (keeping its
                // transactions pooled) instead of admitting it (issue #1145).
                (!cache.unreachable.contains_key(&url)).then_some(())?;
                cache
                    .providers
                    .get(&url)
                    .cloned()
                    .or_else(|| {
                        self.policy
                            .check(&rpc.http)
                            .map_err(|reason| {
                                // Log once per advertisement, not once per seal, so an operator
                                // can tell a refused endpoint from an unreachable one without the
                                // line repeating on every batch.
                                if cache.refused.insert(url.clone()) {
                                    warn!(
                                        target: "worker::forward",
                                        validator = %key,
                                        endpoint = %rpc.http,
                                        %reason,
                                        "refusing to forward to a non-public advertised RPC \
                                         endpoint; set `allow_private_forward_targets` to permit it"
                                    );
                                }
                            })
                            .ok()
                            .and_then(|()| {
                                url.parse()
                                    .map_err(|err| {
                                        debug!(
                                            target: "worker::forward",
                                            endpoint = %rpc.http,
                                            %err,
                                            "skipping validator with an unparseable RPC endpoint"
                                        );
                                    })
                                    .ok()
                            })
                            .map(|parsed| {
                                let provider = capped_provider(parsed);
                                cache.providers.insert(url.clone(), provider.clone());
                                provider
                            })
                    })
                    .map(|provider| (*key, (url, provider)))
            })
            .collect();
        cache.publish_coverage();
        providers
    }

    /// Spawn the background task that forwards one batch, holding `permit` for its lifetime.
    ///
    /// Split out from [`TxnForwarder::forward_txns`] so the admission decision and the work it
    /// admits read separately. The task is bounded in both directions that matter: `permit` caps
    /// how many of these exist at once ([`MAX_CONCURRENT_FORWARDS`]), and the batch deadline
    /// caps how long this one lives ([`FORWARD_BATCH_BUDGET`]). The transaction bytes a node can
    /// have pinned in forwards at any moment are therefore the product of two constants rather
    /// than a function of its inbound rate.
    fn spawn_forward(
        &self,
        permit: OwnedSemaphorePermit,
        transactions: Vec<Vec<u8>>,
        committee_slots: Vec<BlsPublicKey>,
        committee_size: u64,
        providers: BTreeMap<BlsPublicKey, (String, RootProvider)>,
    ) {
        // Fallback order: every usable endpoint, so a transaction whose owning validator has
        // not advertised (or is unreachable) can still reach the committee. Shuffled afresh
        // per forward, so the redirect load of a downed owner spreads across the committee
        // and no choice of committee key buys a position anywhere in the walk (issues #1173,
        // #1277). Per forward, not per transaction: every transaction of one forward walks
        // the same order, so one account's transactions stay on one fallback validator
        // within a batch (nonce-gap hygiene), matching the owner routing below.
        let fallbacks = shuffled_fallbacks(providers.keys().cloned().collect(), &mut rand::rng());
        let cache = Arc::clone(&self.cache);
        let requeue_pool = self.requeue_pool.clone();

        self.task_spawner.spawn_task("forward-txns", async move {
            // Moved in rather than released when `forward_txns` returned, so capacity comes
            // back when this forward actually finishes.
            let _permit = permit;
            let deadline = Instant::now() + FORWARD_BATCH_BUDGET;
            // The point in time the first requeue may land; see [`REQUEUE_GRACE`].
            let requeue_ready = Instant::now() + REQUEUE_GRACE;
            let queued = transactions.len();
            let mut delivered = 0_usize;
            let mut rejected = 0_usize;
            let mut unconfirmed = 0_usize;
            let mut unreached = 0_usize;
            // Transactions that got no verdict, and how the worker's own pool took them back
            // (issue #1145). Requeueing happens per transaction, as each verdict lands, so an
            // epoch-boundary abort of this task loses at most the transactions it had not
            // walked yet rather than the whole batch.
            let mut no_verdict = 0_usize;
            let mut requeue = RequeueTally::default();
            // Endpoints this task proved unreachable. Each demotion is published to the shared
            // cache at the failure itself, so admission for batches sealed while this task is
            // still walking stops counting the endpoint at once, and the set doubles as the
            // within-batch skip list, so later transactions here do not re-pay the send
            // timeout against a proven-dead endpoint. A later delivery through the same
            // endpoint clears both. Endpoints that answered they are over a limit are skipped
            // for the rest of the batch too. Mutex-wrapped like the held rejection: the walk
            // holds only a shared reference ([`walk_fallback_chain`]).
            let skipped_endpoints = Mutex::new(SkippedEndpoints::default());
            // How many transactions the loop pulled before the batch deadline ended it;
            // everything at and past this index is the abandoned (also undelivered) tail.
            let mut pulled = 0_usize;
            // `map_while` is what ends the batch at the deadline: it runs as the loop pulls each
            // transaction, so every iteration sees the budget left at that moment and the batch
            // stops at the first transaction that finds none.
            let budgeted = transactions.iter().enumerate().map_while(|(idx, tx)| {
                next_txn_budget(deadline, Instant::now()).map(|left| (idx, tx, left))
            });

            for (idx, tx, txn_budget) in budgeted {
                pulled = idx + 1;
                // A budget below [`FORWARD_TX_BUDGET`] means the batch deadline is what clamped
                // it (see [`next_txn_budget`]). On its own that says nothing about how this
                // transaction ends: a clamped budget can still carry a whole fast-failing
                // fallback chain to a real verdict, so the tally below also requires that the
                // budget actually expired.
                let deadline_clamped = txn_budget < FORWARD_TX_BUDGET;
                // Route by sender so all transactions from one account land on the same
                // validator (matches `submit_txn_if_mine`), then fall back to any endpoint.
                let owner = owning_validator(tx, committee_size, &committee_slots);
                let hash = keccak256(tx);
                let accepted_by = requeue_pool
                    .as_ref()
                    .map(|pool| pool.pending_forwards().accepted_by(&hash))
                    .unwrap_or_default();
                let had_acceptance = !accepted_by.is_empty();
                let ordered = remaining_targets(owner, &fallbacks, &accepted_by);

                // Bound the whole fallback chain for this transaction: even if every advertised
                // validator accepts the connection but never answers, one transaction cannot cost
                // more than `FORWARD_TX_BUDGET` before the next transaction proceeds.
                // A first verdict the walk has banked escapes the budget through this slot:
                // cancellation drops the walk and everything in it, and a verdict a validator
                // already gave must not vanish with it (issues #1167, #1366).
                let held_verdict = Mutex::new(None);
                let chain = timeout(
                    txn_budget,
                    walk_fallback_chain(
                        tx.as_slice(),
                        ordered,
                        &providers,
                        &held_verdict,
                        &skipped_endpoints,
                        &cache,
                    ),
                )
                .await;
                // `Err` from the timeout is the budget itself expiring, as opposed to the
                // chain returning [`ForwardOutcome::NoEndpointReached`] as a verdict; the
                // tally below needs the two apart, so remember which happened before
                // collapsing them into one outcome.
                let budget_expired = chain.is_err();
                let outcome = expired_walk_outcome(chain, &held_verdict);

                match outcome {
                    ForwardOutcome::Delivered(validator) => {
                        delivered += 1;
                        requeue_pool.as_ref().into_iter().for_each(|pool| {
                            pool.pending_forwards().accepted(&hash, *validator);
                        });
                    }
                    ForwardOutcome::Rejected(_)
                    | ForwardOutcome::Unconfirmed(_)
                    | ForwardOutcome::NoEndpointReached
                        if had_acceptance =>
                    {
                        // Earlier acknowledgements remain pending until inclusion or expiry.
                        // Exhausting fresh endpoints never resets the route to a known censor.
                        requeue_pool.as_ref().into_iter().for_each(|pool| {
                            pool.pending_forwards().defer(&hash);
                        });
                    }
                    ForwardOutcome::Rejected(reason) => {
                        requeue_pool.as_ref().into_iter().for_each(|pool| {
                            pool.pending_forwards().remove(&hash);
                        });
                        rejected += 1;
                        warn!(
                            target: "worker::forward",
                            reason = %reason,
                            "the forwarded transaction was rejected; no validator accepted it"
                        )
                    }
                    // One rejection among validators that could not judge the transaction is no
                    // verdict (see [`walk_fallback_chain`]), until it has gone unconfirmed on
                    // [`MAX_UNCONFIRMED_REQUEUES`] walks: the next one makes it final, so a
                    // lasting split cannot cycle the transaction through the pool forever.
                    ForwardOutcome::Unconfirmed(reason) => {
                        let may_requeue = requeue_pool.as_ref().is_none_or(|pool| {
                            pool.pending_forwards().unconfirmed(&hash, MAX_UNCONFIRMED_REQUEUES)
                        });
                        if may_requeue {
                            unconfirmed += 1;
                            no_verdict += 1;
                            requeue = requeue.add(
                                requeue_one(requeue_pool.as_ref(), requeue_ready, tx.clone()).await,
                            );
                            // debug: with every honest pool full this repeats for each
                            // transaction on every pass, and the batch summary below already
                            // reports the requeue
                            debug!(
                                target: "worker::forward",
                                reason = %reason,
                                "one validator rejected the forwarded transaction and the others \
                                 could not judge it; returning it to the pool"
                            )
                        } else {
                            requeue_pool.as_ref().into_iter().for_each(|pool| {
                                pool.pending_forwards().remove(&hash);
                            });
                            rejected += 1;
                            warn!(
                                target: "worker::forward",
                                reason = %reason,
                                walks = u32::from(MAX_UNCONFIRMED_REQUEUES) + 1,
                                "a lone rejection of the forwarded transaction stayed unconfirmed \
                                 on every walk; dropping it as rejected"
                            )
                        }
                    }
                    // A deadline-clamped budget expired mid-chain: the batch budget, not
                    // endpoint behavior, is what cut this transaction short, so it belongs to
                    // the abandoned remainder below, not to `unreached`. Both conditions
                    // matter: an expired *full* budget is endpoint behavior (a chain of
                    // unresponsive validators), and a verdict reached inside a clamped budget
                    // is a real verdict; each of those counts as `unreached` in the arm below.
                    ForwardOutcome::NoEndpointReached if budget_expired && deadline_clamped => {
                        no_verdict += 1;
                        requeue = requeue
                            .add(requeue_one(requeue_pool.as_ref(), requeue_ready, tx.clone()).await);
                        warn!(
                            target: "worker::forward",
                            "batch budget expired before this transaction could reach a validator RPC"
                        )
                    }
                    ForwardOutcome::NoEndpointReached => {
                        unreached += 1;
                        no_verdict += 1;
                        requeue = requeue
                            .add(requeue_one(requeue_pool.as_ref(), requeue_ready, tx.clone()).await);
                        // Behind busy endpoints this repeats for every transaction of every
                        // batch, so the batch's one line below stands for it.
                        if lock(&skipped_endpoints).busy.is_empty() {
                            warn!(
                                target: "worker::forward",
                                "could not forward transaction to any advertised validator RPC"
                            )
                        }
                    }
                }
            }

            // The per-transaction losses, counted per batch rather than per event. A rejection
            // is a considered verdict a validator saw; an unconfirmed rejection met validators
            // that could not judge the transaction; an unreached transaction exhausted its whole
            // fallback chain. All are transactions this node accepted and this attempt did not
            // deliver, so all subtract from the queued denominator - see [`ForwardDropReason`]
            // for which are alertable and which went back to the pool.
            [
                (ForwardDropReason::Rejected, rejected),
                (ForwardDropReason::Unconfirmed, unconfirmed),
                (ForwardDropReason::Unreached, unreached),
            ]
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .for_each(|(reason, count)| {
                ForwarderMetrics::record_txns_dropped(
                    reason,
                    u64::try_from(count).unwrap_or(u64::MAX),
                );
            });

            // Everything the batch deadline cut off: whatever `map_while` stopped short of,
            // plus any transaction whose deadline-clamped budget expired mid-chain. Derived
            // from the individual outcome tallies rather than from a count of loop iterations
            // so a sliver-budget transaction counts as abandoned instead of passing as a
            // full-budget attempt. Counted as well as logged: a batch the node accepted and
            // then gave up on is an absorbed failure, invisible otherwise.
            let abandoned = queued.saturating_sub(delivered + rejected + unconfirmed + unreached);
            if abandoned > 0 {
                warn!(
                    target: "worker::forward",
                    abandoned,
                    delivered,
                    rejected,
                    unconfirmed,
                    unreached,
                    budget_secs = FORWARD_BATCH_BUDGET.as_secs(),
                    "batch forward budget elapsed; abandoning the rest of the batch"
                );
                ForwarderMetrics::record_txns_abandoned(
                    u64::try_from(abandoned).unwrap_or(u64::MAX),
                );
            }

            // Report the endpoints this task demoted. Each was already published to admission
            // at its failure; an endpoint that later delivered was cleared again and is not
            // counted here.
            let (demoted, busy) = {
                let skipped = lock(&skipped_endpoints);
                (skipped.unreachable.len(), skipped.busy.len())
            };
            if busy > 0 {
                info!(
                    target: "worker::forward",
                    busy,
                    unreached,
                    "validator RPC endpoints are over a limit; skipped them for this batch"
                );
            }
            if demoted > 0 {
                warn!(
                    target: "worker::forward",
                    demoted,
                    cooldown_secs = UNREACHABLE_COOLDOWN.as_secs(),
                    "demoting unreachable validator RPC endpoints from forward admission"
                );
                ForwarderMetrics::record_endpoints_demoted(
                    u64::try_from(demoted).unwrap_or(u64::MAX),
                );
            }

            // The abandoned tail never got a verdict either: requeue it the same way. The
            // builder pruned the whole batch as mined at admission, so a transaction that is
            // not requeued is in no pool and no table. A considered rejection is a verdict
            // and is never requeued; a requeued transaction that was in fact delivered is
            // dropped by the destination pool as a duplicate on the next forward
            // ("already known").
            no_verdict += queued.saturating_sub(pulled);
            requeue = futures::stream::iter(transactions.into_iter().skip(pulled))
                .then(|tx| requeue_one(requeue_pool.as_ref(), requeue_ready, tx))
                .fold(requeue, |tally, outcome| async move { tally.add(outcome) })
                .await;
            // One line per batch, not per transaction: with every honest pool full this path
            // runs on every pass. A refusal is a loss this node accepted and cannot recover,
            // so it is a warning; each one is also counted with its reason.
            if requeue.refused > 0 {
                warn!(
                    target: "worker::forward",
                    undelivered = no_verdict,
                    requeued = requeue.requeued,
                    refused = requeue.refused,
                    "the worker's pool refused undelivered forwarded transactions; they are dropped"
                );
            } else if no_verdict > 0 {
                info!(
                    target: "worker::forward",
                    undelivered = no_verdict,
                    requeued = requeue.requeued,
                    "returned undelivered forwarded transactions to the worker's pool"
                );
            }
            Ok(())
        });
    }
}

/// How the undelivered transactions of one forward task fared on their way back to the pool.
#[derive(Clone, Copy, Debug, Default)]
struct RequeueTally {
    /// Transactions the pool took back.
    requeued: usize,
    /// Transactions the pool refused, now in no pool and no table.
    refused: usize,
}

impl RequeueTally {
    /// Count one [`requeue_one`] outcome; `None` (no pool to return to) counts nowhere.
    fn add(self, outcome: Option<Requeued>) -> Self {
        match outcome {
            Some(Requeued::Added) => Self { requeued: self.requeued + 1, ..self },
            Some(Requeued::Refused(_)) => Self { refused: self.refused + 1, ..self },
            Some(Requeued::Present) | None => self,
        }
    }
}

/// Return one undelivered transaction to the worker's own pool, no earlier than `ready_at`.
///
/// The wait orders the requeue after the batch builder's prune of this batch (the ack+prune
/// path this task races; see [`REQUEUE_GRACE`]). It is a point in time, not a per-call delay,
/// so only a task's first requeue can actually sleep. Returns `None` with no pool to return to
/// (tests). A pool refusal (full, replaced, already executed, or bytes that no longer recover)
/// drops the transaction; [`WorkerTxPool::requeue_forwarded`] counts it by reason and it is
/// not retried. The metrics move per transaction, so an epoch-boundary abort of the task cannot
/// erase requeues that already happened.
async fn requeue_one(
    pool: Option<&WorkerTxPool>,
    ready_at: Instant,
    tx: Vec<u8>,
) -> Option<Requeued> {
    tokio::time::sleep_until(ready_at).await;
    let hash = keccak256(&tx);
    OptionFuture::from(pool.map(|pool| async move {
        pool.pending_forwards().reinserting(&hash, std::time::Instant::now());
        let requeued = pool.requeue_forwarded(&hash, &tx).await;
        pool.pending_forwards().reinserted(&hash, requeued.present());
        requeued
    }))
    .await
}

impl TxnForwarder for WorkerRpcForwarder {
    fn forward_txns(
        &self,
        transactions: Vec<Vec<u8>>,
        committee_slots: Vec<BlsPublicKey>,
        validator_rpcs: Vec<(BlsPublicKey, RpcInfo)>,
    ) -> bool {
        let committee_size = committee_slots.len() as u64;
        let queued = transactions.len();
        let queued_total = u64::try_from(queued).unwrap_or(u64::MAX);
        if queued > 0 {
            // The base series the drop and abandon counters read against: every transaction
            // handed to the forwarder, counted before any admission decision.
            ForwarderMetrics::record_txns_queued(queued_total);
        }
        // Nothing to forward, or nowhere to forward it to: neither is a fault, so neither
        // warns - the worker warns and counts its own guard on the production path. But a
        // batch with nowhere to go is still dropped, so it is counted (issue #1133).
        let targets_known = committee_size > 0 && !validator_rpcs.is_empty();
        if queued > 0 && !targets_known {
            ForwarderMetrics::record_txns_dropped(ForwardDropReason::EmptyCommittee, queued_total);
        }
        let discovered =
            (queued > 0 && targets_known).then(|| self.cached_providers(&validator_rpcs));
        // Endpoints were advertised but none of them resolved to a provider that may be asked now
        // (every one refused, demoted or paused). That is a fault, and the batch is refused for it
        // so the caller keeps its transactions.
        let admissible = discovered.filter(|providers| {
            let usable = {
                let cache = self.cache.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                providers.values().any(|(endpoint, _)| !cache.is_paused(endpoint))
            };
            if !usable {
                warn!(
                    target: "worker::forward",
                    "no usable validator RPC endpoints; refusing the batch so the caller keeps \
                     its transactions"
                );
                ForwarderMetrics::record_txns_dropped(
                    ForwardDropReason::NoUsableEndpoint,
                    queued_total,
                );
            }
            usable
        });

        // Admission control. Reached after the cache refresh above, so eviction of
        // no-longer-advertised endpoints keeps happening while batches are being shed, and
        // before any spawn here, so a batch this node has no capacity to forward never becomes
        // a forward task holding its bytes. (`disburse_txns` calls this synchronously and keeps
        // the batch pooled on refusal: issue #1132.) Try-acquire, not acquire: see
        // [`MAX_CONCURRENT_FORWARDS`] for why a batch that finds no permit is refused rather
        // than queued behind one.
        admissible.is_some_and(|providers| {
            Arc::clone(&self.forwards_in_flight).try_acquire_owned().map_or_else(
                |_| {
                    warn!(
                        target: "worker::forward",
                        transactions = queued,
                        capacity = MAX_CONCURRENT_FORWARDS,
                        "forward capacity exhausted; refusing a sealed batch rather than queueing it"
                    );
                    ForwarderMetrics::record_batch_shed();
                    // The transaction-level count beside the batch-level one, so shed batches
                    // subtract from the queued denominator like every other drop.
                    ForwarderMetrics::record_txns_dropped(ForwardDropReason::BatchShed, queued_total);
                    false
                },
                move |permit| {
                    let retained = if self.requeue_pool.is_some() {
                        self.requeue_pool.as_ref().and_then(|pool| pool.admit_forwards(transactions))
                    } else {
                        Some(transactions)
                    };
                    if retained.is_none() {
                        ForwarderMetrics::record_batch_shed();
                        ForwarderMetrics::record_txns_dropped(ForwardDropReason::BatchShed, queued_total);
                        warn!(target: "worker::forward", "cannot retain forwarding batch; leaving it pooled");
                    }
                    retained.is_some_and(|transactions| {
                        if !transactions.is_empty() {
                            self.spawn_forward(
                                permit,
                                transactions,
                                committee_slots,
                                committee_size,
                                providers,
                            );
                        }
                        true
                    })
                },
            )
        })
    }
}

/// Budget for the next transaction of a batch whose whole-batch deadline is `deadline`.
///
/// `None` once `now` has reached the deadline, which is how a batch stops early rather than
/// running for `transactions.len()` per-transaction budgets. Otherwise the per-transaction
/// [`FORWARD_TX_BUDGET`], clamped to whatever is left, so the last transaction a batch attempts
/// cannot carry its task past [`FORWARD_BATCH_BUDGET`].
fn next_txn_budget(deadline: Instant, now: Instant) -> Option<Duration> {
    let remaining = deadline.saturating_duration_since(now);
    (!remaining.is_zero()).then(|| remaining.min(FORWARD_TX_BUDGET))
}

/// The fallback dial order for one spawned forward: `fallbacks` shuffled uniformly with `rng`.
///
/// Without a shuffle the order derives from the raw byte sort of the committee's BLS public
/// keys, which a validator can grind offline. A key that sorts first bought a permanent first
/// claim on every fallback-routed transaction (issue #1173), and under the per-forward
/// rotation that replaced the raw sort the relative order was still the key sort, so a ground
/// key could sit directly behind a chosen predecessor and inherit its redirects whenever that
/// predecessor was down (issue #1277). Ranking every entry by a fresh random draw per forward
/// leaves no order structure to grind: first position and every successor are uniform per
/// forward. Forwarding is a local networking choice on this observer, not a consensus input,
/// so the nondeterminism is safe. Owner-first routing is unchanged: the owner is dialed ahead
/// of this list (see [`WorkerRpcForwarder::spawn_forward`]).
fn shuffled_fallbacks(mut fallbacks: Vec<BlsPublicKey>, rng: &mut impl Rng) -> Vec<BlsPublicKey> {
    // Fisher-Yates, in place: uniform over all permutations, O(n), and it reuses the caller's
    // allocation rather than staging the list through a map.
    fallbacks.shuffle(rng);
    fallbacks
}

/// Route a later submission only to validators that have not already acknowledged this transaction.
fn remaining_targets<'a>(
    owner: Option<BlsPublicKey>,
    fallbacks: &'a [BlsPublicKey],
    accepted_by: &'a BTreeSet<BlsPublicKey>,
) -> impl Iterator<Item = BlsPublicKey> + 'a {
    owner.into_iter().chain(fallbacks.iter().copied()).filter(|key| !accepted_by.contains(key))
}

/// Return the BLS key of the committee slot that owns `tx_bytes`, matching the receiver-side
/// routing in `submit_txn_if_mine`. Returns `None` if the transaction cannot be recovered or the
/// derived slot is out of range.
fn owning_validator(
    tx_bytes: &[u8],
    committee_size: u64,
    committee_slots: &[BlsPublicKey],
) -> Option<BlsPublicKey> {
    let recovered = recover_raw_transaction(tx_bytes).ok()?;
    let sender = recovered.signer();
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(&sender.as_slice()[0..8]);
    let slot = (u64::from_le_bytes(bytes) % committee_size) as usize;
    committee_slots.get(slot).cloned()
}

/// Walk one transaction across the `ordered` validators until one accepts it, or two reject it
/// without an acceptance.
///
/// The advisory-until-confirmed rejection is byzantine hardening (issue #1167). Sender routing
/// hands every transaction from one account to the same owning validator first, so under a
/// stop-on-first-verdict rule that one validator's word decided the transaction's fate: a
/// byzantine owner could fabricate a rejection and censor the account, with no honest validator
/// ever consulted. A first considered rejection is therefore held rather than returned, and the
/// walk goes on until a second validator either rejects too - an honest rejection repeats
/// everywhere, because validators share consensus state - or delivers the transaction, which
/// overrides the held rejection and is counted and logged as a byzantine signal
/// ([`ForwarderMetrics::record_rejection_overridden`]).
///
/// A rejection that reaches the end of the chain unconfirmed stands only when no other
/// validator answered that it could not judge the transaction ([`Disposition::Unjudged`]): then
/// no other validator was able to confirm or contradict it, and the one verdict there is
/// decides. A validator whose pool was full, that failed internally, whose worker lane is
/// inactive or whose endpoint is over a limit was reachable and might have accepted the
/// transaction at another moment, so its answer leaves the lone rejection without a verdict: the
/// walk reports [`ForwardOutcome::Unconfirmed`] and the caller returns the transaction to the
/// pool, at most [`MAX_UNCONFIRMED_REQUEUES`] times. Without this, every honest validator's pool
/// being full handed the decision back to whichever single validator answered `-32000`, byzantine
/// or merely serving from an inactive worker. Two answers do not have this effect. A node-local
/// refusal ([`Disposition::TryNext`], such as "transaction underpriced" under that operator's
/// minimum fee) is a judgment its validator would repeat on every walk, so returning the
/// transaction would only loop it. An unreachable validator's endpoint is demoted at the failure,
/// so the next walk would not dial it either and would end on the same lone rejection.
///
/// The same rule survives the caller's per-transaction budget cancelling the walk mid-chain: the
/// held verdict is mirrored into `held`, with what the walk heard before the cut, and
/// [`expired_walk_outcome`] reads it back rather than letting cancellation erase it.
/// Confirmation raises the collusion a censoring rejection needs from one validator to two; it
/// is hardening against a single liar, not a quorum guarantee.
///
/// A first acceptance ends the walk, including "already known". The pool retains the transaction
/// and permits a different validator's submission only after its inclusion window elapses. The
/// accepting identity replaces any held rejection, so retries can exclude that validator.
///
/// The healthy path costs one send. Every validator is tried at most once per walk under the
/// existing send, transaction and batch budgets. Canonical inclusion retires the retained payload;
/// missing inclusion permits later walks that exclude earlier acknowledging validators. Retention
/// expires after its overall lifetime, so inclusion still requires progress and a reachable honest
/// validator within that bound.
///
/// The walk also carries the endpoint demotion of issue #1145: an endpoint already recorded as
/// unreachable in `skipped` is passed over, a send that produced no JSON-RPC verdict demotes its
/// endpoint - into `skipped` and into the admission side of `cache`, at the failure itself - and a
/// later delivery through the same endpoint lifts a demotion this batch recorded. An endpoint that
/// answers that it is over a limit ([`Disposition::Busy`]) is paused in `cache` instead: this
/// batch asks it nothing more and other batches ask it nothing until the pause ends, and each walk
/// that passes over it counts it as a validator that could not judge the transaction. A send that
/// times out after the endpoint gave another send that answer counts as the same answer.
async fn walk_fallback_chain(
    tx: &[u8],
    ordered: impl Iterator<Item = BlsPublicKey>,
    providers: &BTreeMap<BlsPublicKey, (String, RootProvider)>,
    held: &Mutex<Option<HeldVerdict>>,
    skipped: &Mutex<SkippedEndpoints>,
    cache: &Mutex<EndpointCache>,
) -> ForwardOutcome {
    use futures::TryStreamExt as _;
    // Each advertised validator at most once, in fallback order, with its endpoint and
    // provider attached. The unreachable filter is the within-batch half of the demotion
    // (issue #1145): an endpoint this task already proved dead is not re-dialed, and the
    // filter runs as the stream pulls each target, so it also sees demotions recorded
    // earlier in this same walk.
    let mut tried = BTreeSet::new();
    let targets = ordered
        .filter(|key| tried.insert(*key))
        .filter_map(|key| providers.get(&key).map(|(endpoint, provider)| (key, endpoint, provider)))
        .filter(|(_, endpoint, _)| !lock(skipped).unreachable.contains(*endpoint));
    // A short-circuiting fold: `Ok` carries the first verdict between attempts, with whether any
    // validator answered that it could not judge the transaction so far, and `Err` carries a
    // terminal verdict out of the walk. A delivery dominates any rejection.
    futures::stream::iter(targets)
        .map(Ok)
        .try_fold(
            (None::<HeldVerdict>, false),
            |(pending_verdict, unjudged_seen), (key, endpoint, provider)| async move {
                // Over a limit, by its answer to this batch or to another one: not asked, but its
                // validator might have accepted the transaction, so it counts as one that could
                // not judge it. It stays skipped for the rest of the batch even if its pause ends
                // first, so that one account's transactions do not move back and forth between
                // two validators.
                let paused = lock(cache).is_paused(endpoint);
                if lock(skipped).skip_busy(endpoint, paused) {
                    return Ok((hold_unjudged(pending_verdict, held), true));
                }
                // Taken after the pause was checked, so a send that begins once a pause is over
                // never counts as one from before it.
                let sent = Instant::now();
                // Bound each validator's round-trip: an endpoint that accepts the connection but
                // never answers must not stall the whole fallback chain.
                let disposition = timeout(FORWARD_SEND_TIMEOUT, provider.send_raw_transaction(tx))
                    .await
                    .map_or_else(
                        |_elapsed| {
                            let reason = "send timed out".to_string();
                            // It has answered another send since this one began, that it is over a
                            // limit: this one waited there too long, and the endpoint is not dead.
                            if lock(cache).sent_before_pause(endpoint, sent) {
                                Disposition::Busy { reason, retry_after: None }
                            } else {
                                Disposition::Unreachable(reason)
                            }
                        },
                        |res| res.err().map_or(Disposition::Delivered, classify_error),
                    );
                match disposition {
                    Disposition::Busy { retry_after, .. } => {
                        lock(cache).pause_endpoint(endpoint, sent, retry_after);
                        lock(skipped).skip_busy(endpoint, true);
                    }
                    Disposition::Delivered
                    | Disposition::Rejected(_)
                    | Disposition::TryNext(_)
                    | Disposition::Unjudged(_)
                    | Disposition::Unreachable(_) => lock(cache).resume_endpoint(endpoint, sent),
                }

                match disposition {
                    Disposition::Delivered => {
                        // A delivery proves the endpoint reachable again: lift any demotion this
                        // task recorded, locally and in admission, so a single earlier blip (one
                        // timed-out send against an otherwise healthy validator) cannot hold a
                        // delivering endpoint out (issue #1145).
                        if lock(skipped).unreachable.remove(endpoint) {
                            cache
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .recover_endpoint(endpoint);
                        }
                        pending_verdict.iter().for_each(|verdict| match verdict {
                            HeldVerdict::Rejected { validator, reason, .. } => {
                                ForwarderMetrics::record_rejection_overridden();
                                warn!(
                                    target: "worker::forward",
                                    rejected_by = %validator,
                                    delivered_by = %key,
                                    reason = %reason,
                                    "one validator rejected a transaction another validator accepted; \
                                     the rejecting validator answered from divergent state or is byzantine"
                                );
                            }
                            HeldVerdict::Delivered(_) => {}
                        });
                        // Stop after one acceptance. The pool watches actual inclusion before
                        // making a submission to another validator eligible.
                        *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
                            Some(HeldVerdict::Delivered(Box::new(key)));
                        Err(ForwardOutcome::Delivered(Box::new(key)))
                    }
                    Disposition::Rejected(reason) => {
                        // A second considered rejection confirms the held one. The `tried` set
                        // keeps the two verdicts from distinct validators, which is what a single
                        // byzantine validator cannot produce alone.
                        if pending_verdict.is_some() {
                            Err(ForwardOutcome::Rejected(reason))
                        } else {
                            debug!(
                                target: "worker::forward",
                                validator = %key,
                                reason = %reason,
                                "validator rejected the forwarded transaction; walking on for a \
                                 second verdict before giving up on it"
                            );
                            // Mirror the verdict into `held` so it survives the caller's budget
                            // cancelling this walk mid-chain (see [`expired_walk_outcome`]).
                            let verdict = HeldVerdict::Rejected {
                                validator: Box::new(key),
                                reason,
                                unjudged_seen,
                            };
                            *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
                                Some(verdict.clone());
                            Ok((Some(verdict), unjudged_seen))
                        }
                    }
                    // A node-local refusal: reachable, so not demoted, and another validator may
                    // accept the transaction, so try the next one. This validator judged the
                    // transaction, so a held rejection stays as it is.
                    Disposition::TryNext(reason) => {
                        debug!(
                            target: "worker::forward",
                            reason = %reason,
                            "validator RPC refused the forwarded transaction for a node-local \
                             reason; trying next"
                        );
                        Ok((pending_verdict, unjudged_seen))
                    }
                    // Endpoint-local, but the server answered (full pool, internal error, inactive
                    // worker, over a limit): reachable, so not demoted, and the transaction's fate
                    // is unknown here; try the next validator. A held rejection can no longer stand
                    // alone, since this validator might have accepted the transaction.
                    Disposition::Unjudged(reason) | Disposition::Busy { reason, .. } => {
                        debug!(
                            target: "worker::forward",
                            reason = %reason,
                            "validator RPC could not judge the forwarded transaction; trying next"
                        );
                        Ok((hold_unjudged(pending_verdict, held), true))
                    }
                    // The endpoint gave no verdict: publish the demotion at the failure itself,
                    // not at task end, so batches sealed while this task is still walking already
                    // find the endpoint unusable at admission and the cooldown runs from the
                    // failure (issue #1145). No verdict is no confirmation either: the held
                    // verdict, if any, walks on unchanged.
                    Disposition::Unreachable(reason) => {
                        if lock(skipped).unreachable.insert(endpoint.clone()) {
                            cache
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .demote_endpoint(endpoint);
                        }
                        debug!(
                            target: "worker::forward",
                            reason = %reason,
                            "validator RPC endpoint was unreachable; trying next"
                        );
                        Ok((pending_verdict, unjudged_seen))
                    }
                }
            },
        )
        .await
        // Preserve a lone verdict when there are no more validators to consult.
        .map(|(pending_verdict, _)| {
            pending_verdict.map_or(ForwardOutcome::NoEndpointReached, HeldVerdict::into_outcome)
        })
        .unwrap_or_else(|verdict| verdict)
}

/// The endpoints one forward task no longer asks, by why.
#[derive(Debug, Default)]
struct SkippedEndpoints {
    /// Endpoints whose send produced no verdict, each demoted in the shared cache as well. Their
    /// validators count for nothing in a walk.
    unreachable: BTreeSet<String>,
    /// Endpoints that were over a limit when this task came to them. Their validators count as
    /// ones that could not judge the transaction.
    busy: BTreeSet<String>,
}

impl SkippedEndpoints {
    /// Whether to skip `endpoint` as busy: it is paused now, or was when this task last came to
    /// it.
    fn skip_busy(&mut self, endpoint: &str, paused: bool) -> bool {
        if paused {
            self.busy.insert(endpoint.to_owned());
        }
        paused || self.busy.contains(endpoint)
    }
}

/// Lock `mutex`, also after a panic elsewhere while it was held: what it guards here is whole
/// after every step.
fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Note that a validator could not judge the transaction: the verdict to walk on with, mirrored
/// into `held` so that it survives the caller's budget cancelling the walk.
fn hold_unjudged(
    pending_verdict: Option<HeldVerdict>,
    held: &Mutex<Option<HeldVerdict>>,
) -> Option<HeldVerdict> {
    let pending_verdict = pending_verdict.map(HeldVerdict::after_unjudged);
    if let Some(verdict) = &pending_verdict {
        *lock(held) = Some(verdict.clone());
    }
    pending_verdict
}

/// A verdict retained while a rejected transaction seeks a second validator's opinion.
#[derive(Clone, Debug, PartialEq, Eq)]
enum HeldVerdict {
    /// One validator accepted the transaction; subsequent rejections cannot erase it.
    Delivered(Box<BlsPublicKey>),
    /// One validator rejected the transaction before any validator accepted it.
    Rejected {
        /// The validator whose rejection a later acceptance would contradict.
        /// Heap-stored so the large BLS key does not inflate every delivery verdict.
        validator: Box<BlsPublicKey>,
        /// The bounded rejection reason retained for reporting.
        reason: String,
        /// Whether another validator in this walk, before or after the rejection, answered
        /// that it could not judge the transaction. If so, the rejection is no verdict on its
        /// own (see [`walk_fallback_chain`]).
        unjudged_seen: bool,
    },
}

impl HeldVerdict {
    /// Record that another validator answered that it could not judge the transaction after
    /// this verdict was held.
    fn after_unjudged(self) -> Self {
        match self {
            Self::Rejected { validator, reason, .. } => {
                Self::Rejected { validator, reason, unjudged_seen: true }
            }
            delivered @ Self::Delivered(_) => delivered,
        }
    }

    /// Preserve the verdict when the walk exhausts its validators or its budget.
    fn into_outcome(self) -> ForwardOutcome {
        match self {
            Self::Delivered(validator) => ForwardOutcome::Delivered(validator),
            Self::Rejected { reason, unjudged_seen: false, .. } => ForwardOutcome::Rejected(reason),
            Self::Rejected { reason, unjudged_seen: true, .. } => {
                ForwardOutcome::Unconfirmed(reason)
            }
        }
    }
}

/// The transaction's outcome once its budget-timed walk resolves.
///
/// `Ok` is the walk's own verdict. `Err` means [`FORWARD_TX_BUDGET`] (or the batch deadline's
/// clamp of it) expired and cancelled the walk mid-chain; a verdict the walk had already
/// banked in `held` still stands - the same rule as reaching the end of the chain unconfirmed
/// (issue #1167) - and only a walk cut short with no verdict at all reports
/// [`ForwardOutcome::NoEndpointReached`]. Without this read-back, a fast verdict followed by
/// unresponsive fallbacks would be tallied as unreached or abandoned, both defined as "never
/// handed to a validator", which would be false.
fn expired_walk_outcome(
    chain: Result<ForwardOutcome, tokio::time::error::Elapsed>,
    held: &Mutex<Option<HeldVerdict>>,
) -> ForwardOutcome {
    chain.unwrap_or_else(|_elapsed| {
        held.lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .map_or(ForwardOutcome::NoEndpointReached, HeldVerdict::into_outcome)
    })
}

/// What to do after one timed attempt to forward a transaction to one validator.
#[derive(Debug, PartialEq, Eq)]
enum Disposition {
    /// The validator accepted the transaction, or it was already in a validator's pool.
    Delivered,
    /// The validator returned a considered rejection of the transaction itself (bad nonce,
    /// invalid, wrong fork). Honest validators would all repeat it, but one validator's
    /// verdict alone is not trusted with the transaction's fate (issue #1167): the chain
    /// holds a first rejection as advisory and walks on until a second validator confirms
    /// or contradicts it.
    Rejected(String),
    /// This endpoint answered with a refusal tied to this validator's own pool contents or
    /// admission config, or with reth's `-32003` catch-all, or the request could not be built
    /// here. The transaction may still be accepted by another validator, but this one judged
    /// it and would answer the same again, so a lone rejection elsewhere still stands.
    TryNext(String),
    /// This endpoint answered that it could not judge the transaction: its pool is full, it
    /// failed internally, or its worker lane is inactive. The transaction may still be accepted
    /// by another validator, and a lone rejection elsewhere in the walk is no verdict, since
    /// this validator might have accepted the transaction with room or an active lane.
    Unjudged(String),
    /// This endpoint answered HTTP 429 or 503: it is over a limit, or has nothing ready behind
    /// it, and sent the transaction nowhere. It counts as [`Self::Unjudged`] does, and the
    /// endpoint is paused ([`BUSY_PAUSE`]) rather than demoted. Also a send that timed out after
    /// the endpoint gave another send that answer.
    Busy {
        /// The bounded reason, for the logs.
        reason: String,
        /// How long the endpoint asked to be left alone (`Retry-After`), if it did.
        retry_after: Option<Duration>,
    },
    /// This endpoint produced no JSON-RPC verdict (send timeout, transport failure, or a
    /// response that carries none). The transaction may still be accepted by another
    /// validator, and the endpoint is demoted from admission for [`UNREACHABLE_COOLDOWN`]
    /// unless a later delivery through it clears the demotion (issue #1145).
    Unreachable(String),
}

/// Terminal result of forwarding one transaction across the ordered validators.
#[derive(Debug, PartialEq, Eq)]
enum ForwardOutcome {
    /// One validator accepted it or already had it. Its identity is retained for retry rotation;
    /// the acknowledgement does not prove inclusion.
    Delivered(Box<BlsPublicKey>),
    /// Two validators independently gave a considered rejection - or one did and no further
    /// validator was reachable to confirm or contradict it - so the chain stopped without
    /// delivery.
    Rejected(String),
    /// One validator rejected the transaction and no second validator confirmed or contradicted
    /// it, but some validator answered that it could not judge the transaction
    /// ([`Disposition::Unjudged`]: a full pool, an internal error, an inactive worker; or
    /// [`Disposition::Busy`]). That validator might have accepted the transaction, so the walk
    /// ended without a verdict and the transaction goes back to the pool, at most
    /// [`MAX_UNCONFIRMED_REQUEUES`] times.
    Unconfirmed(String),
    /// No advertised validator accepted or rejected the transaction (each timed out, was
    /// unreachable or busy, could not judge it, or refused it for a reason of its own).
    NoEndpointReached,
}

/// The forwarder's HTTP transport: alloy's reqwest transport with a response-size cap.
///
/// Mirrors the service `alloy_transport_http::Http<Client>` provides, with two differences. The
/// body is pulled chunk by chunk and refused the moment it exceeds
/// [`MAX_FORWARD_RESPONSE_BYTES`], where the stock transport buffers the entire body before
/// any parse (issue #1275). reqwest's `Client` has no response-size knob of its own, so the
/// bound has to live at this layer. An oversized body surfaces as a transport error, which
/// [`classify_error`] maps to [`Disposition::Unreachable`]: the endpoint is demoted like any
/// other endpoint that produced no verdict. And the body of a busy answer is not read at all
/// (see [`Self::send_capped`]).
#[derive(Clone, Debug)]
struct CappedHttp {
    /// The HTTP client, alloy's own re-exported `reqwest::Client`, so the TLS backend is
    /// exactly what `RootProvider::new_http` would have used.
    client: Client,
    /// The advertised endpoint this transport dials.
    url: Url,
}

impl CappedHttp {
    /// One JSON-RPC round trip with the response read capped.
    ///
    /// Follows the stock reqwest transport step for step - post the request, read the body, map
    /// non-success statuses to HTTP errors that carry it as text, then deserialize - except that
    /// the body arrives through [`collect_capped`], and that a busy answer ([`is_busy_status`])
    /// returns as a [`BusyAnswer`] before its body is read. A JSON-RPC error in an error-status
    /// body is not a verdict: [`classify_error`] goes by the status alone, since a gateway's
    /// own error codes overlap the codes a validator uses.
    ///
    /// Reading a busy answer's body could fail after the status is known (an error page over the
    /// cap, a body that stalls or breaks off), and that failure would replace the status and
    /// demote an endpoint that did answer.
    async fn send_capped(self, req: RequestPacket) -> TransportResult<ResponsePacket> {
        use futures::TryStreamExt as _;
        let resp = self
            .client
            .post(self.url)
            .json(&req)
            .headers(req.headers())
            .send()
            .await
            .map_err(TransportErrorKind::custom)?;
        let status = resp.status();
        if is_busy_status(status.as_u16()) {
            let retry_after = resp
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .and_then(parse_retry_after);
            let busy = BusyAnswer { status: status.as_u16(), retry_after };
            return Err(TransportErrorKind::custom(busy));
        }
        let chunks = futures::stream::try_unfold(resp, |mut resp| async move {
            resp.chunk().await.map(|next| next.map(|bytes| (bytes.to_vec(), resp)))
        })
        .map_err(TransportErrorKind::custom);
        let body = collect_capped(chunks).await?;
        match status.is_success() {
            true => serde_json::from_slice(&body)
                .map_err(|err| TransportError::deser_err(err, String::from_utf8_lossy(&body))),
            false => Err(TransportErrorKind::http_error(
                status.as_u16(),
                String::from_utf8_lossy(&body).into_owned(),
            )),
        }
    }
}

/// The tower plumbing that lets [`CappedHttp`] stand where alloy's stock HTTP transport
/// stands. `poll_ready` is always ready for the same reason the stock transport's is:
/// reqwest applies its own backpressure internally.
impl tower::Service<RequestPacket> for CappedHttp {
    type Response = ResponsePacket;
    type Error = TransportError;
    type Future = TransportFut<'static>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: RequestPacket) -> Self::Future {
        Box::pin(self.clone().send_capped(req))
    }
}

/// Build the provider the forwarder dials one advertised endpoint with.
///
/// Drop-in for `RootProvider::new_http(url)`, routed through [`CappedHttp`] so every response
/// read is bounded by [`MAX_FORWARD_RESPONSE_BYTES`].
fn capped_provider(url: Url) -> RootProvider {
    let is_local = guess_local_url(url.as_str());
    RootProvider::new(RpcClient::new(CappedHttp { client: Client::new(), url }, is_local))
}

/// Accumulate a response body from `chunks`, refusing it once it exceeds
/// [`MAX_FORWARD_RESPONSE_BYTES`].
///
/// The refusal aborts the fold, which drops the stream, which abandons the connection: an
/// oversized body is not just absent from the result, it stops being read.
async fn collect_capped(
    chunks: impl futures::Stream<Item = TransportResult<Vec<u8>>>,
) -> TransportResult<Vec<u8>> {
    use futures::TryStreamExt as _;
    chunks
        .try_fold(Vec::<u8>::new(), |buf, chunk| async move {
            let total = buf.len().saturating_add(chunk.len());
            (total <= MAX_FORWARD_RESPONSE_BYTES)
                // Append in place: rebuilding the accumulator per chunk would be quadratic in
                // chunk count, and the chunking is remote-controlled too.
                .then(|| {
                    let mut buf = buf;
                    buf.extend_from_slice(&chunk);
                    buf
                })
                .ok_or_else(|| {
                    TransportErrorKind::custom_str(&format!(
                        "response body exceeds the {MAX_FORWARD_RESPONSE_BYTES}-byte forward cap"
                    ))
                })
        })
        .await
}

/// Whether an HTTP `status` says that the endpoint is over a limit ([`Disposition::Busy`]).
const fn is_busy_status(status: u16) -> bool {
    matches!(status, 429 | 503)
}

/// The transport error for an answer whose status says that the endpoint is over a limit
/// ([`is_busy_status`]). Its own type, since alloy's HTTP error has no room for a header.
#[derive(Debug, thiserror::Error)]
#[error("HTTP status {status}, body not read")]
struct BusyAnswer {
    /// The HTTP status.
    status: u16,
    /// The wait its `Retry-After` header asks for.
    retry_after: Option<Duration>,
}

/// The wait a `Retry-After` header asks for when it is a number of seconds. The header's other
/// form, a date, counts as no header: the clocks of the two sides may differ.
fn parse_retry_after(value: &str) -> Option<Duration> {
    value.trim().parse().ok().map(Duration::from_secs)
}

/// Clamp one remote-controlled reason string to [`MAX_REASON_BYTES`].
///
/// The cut lands on a `char` boundary at or below the cap, and a clamped reason says how much
/// it dropped, so a truncated log line reads as truncated instead of as the whole message.
fn clamp_reason(message: String) -> String {
    match message.len() <= MAX_REASON_BYTES {
        true => message,
        false => {
            let cut = (0..=MAX_REASON_BYTES)
                .rev()
                .find(|idx| message.is_char_boundary(*idx))
                .unwrap_or(0);
            let kept = message.get(..cut).unwrap_or_default();
            format!("{kept} [truncated {} of {} bytes]", message.len() - cut, message.len())
        }
    }
}

/// Classify a failed `send_raw_transaction` by whether the server returned a JSON-RPC error (a
/// verdict about the transaction) or the transport failed (an endpoint problem).
///
/// Every reason built here is clamped to [`MAX_REASON_BYTES`]: several of them embed
/// remote-controlled bytes (a JSON-RPC error message, an HTTP error's response body), and this
/// is the one choke point every log site and the held-rejection mirror sit downstream of
/// (issue #1275).
fn classify_error(err: RpcError<TransportErrorKind>) -> Disposition {
    match err {
        // The server returned a JSON-RPC verdict: classify it by code and message.
        RpcError::ErrorResp(payload) => {
            classify_server_error(payload.code, payload.message.to_string())
        }
        // Local faults: the request could not even be built or used. They say nothing about
        // the endpoint, so try the next validator without demoting this one.
        RpcError::SerError(err) => Disposition::TryNext(clamp_reason(err.to_string())),
        RpcError::LocalUsageError(err) => Disposition::TryNext(clamp_reason(err.to_string())),
        RpcError::Transport(err) => {
            match err.as_custom().and_then(|err| err.downcast_ref::<BusyAnswer>()) {
                // The endpoint answered that it cannot take the request now. The status decides,
                // not the body: a gateway with no worker ready answers 503 with `-32000`, reth's
                // code for a considered rejection.
                Some(busy) => Disposition::Busy {
                    reason: clamp_reason(busy.to_string()),
                    retry_after: busy.retry_after,
                },
                // No usable verdict from the remote side: a transport failure, a response that
                // does not parse, an empty response, or a capability the endpoint lacks. All
                // demote, as the arms below do.
                None => Disposition::Unreachable(clamp_reason(err.to_string())),
            }
        }
        RpcError::DeserError { err, .. } => Disposition::Unreachable(clamp_reason(err.to_string())),
        RpcError::NullResp => Disposition::Unreachable("null response".to_string()),
        RpcError::UnsupportedFeature(feature) => {
            Disposition::Unreachable(clamp_reason(feature.to_string()))
        }
    }
}

/// Classify a server-side JSON-RPC rejection of a forwarded transaction.
///
/// The message is remote-controlled, so it is clamped before it can reach a log or the held
/// rejection (issue #1275). Clamping before the needle checks below is safe for honest
/// servers: every message the needles match is far shorter than the cap.
fn classify_server_error(code: i64, message: String) -> Disposition {
    let message = clamp_reason(message);
    let lowered = message.to_ascii_lowercase();
    let local_refusal = |needles: &[&str]| {
        code == INVALID_INPUT_RPC_CODE && needles.iter().any(|needle| lowered.contains(needle))
    };
    match () {
        // A full pool or an internal error: this validator could not judge the transaction, and
        // another validator may accept it.
        () if code == POOL_FULL_RPC_CODE && lowered.contains(POOL_FULL_MESSAGE) => {
            Disposition::Unjudged(message)
        }
        () if code == INTERNAL_ERROR_RPC_CODE => Disposition::Unjudged(message),
        // Reth's `-32003` catch-all for invalid-transaction variants: validator-local or not,
        // the next validator is tried, but this one judged the transaction.
        () if code == POOL_FULL_RPC_CODE => Disposition::TryNext(message),
        // Already in a validator's pool: the transaction is delivered.
        () if lowered.contains(ALREADY_KNOWN_MESSAGE) => Disposition::Delivered,
        // The worker lane behind this endpoint is inactive, so it could not judge the
        // transaction. Scoped to `-32000`, like the refusals below, so the substrings cannot
        // hijack a verdict that arrives under any other code.
        () if local_refusal(&INACTIVE_WORKER_MESSAGES) => Disposition::Unjudged(message),
        // A refusal tied to this validator's own pool contents or admission config, not a
        // verdict: the next validator may accept the same bytes.
        () if local_refusal(&NODE_LOCAL_MESSAGES) => Disposition::TryNext(message),
        // Every validator shares consensus state, so a considered rejection repeats everywhere.
        () => Disposition::Rejected(format!("code {code}: {message}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use rand::{rngs::StdRng, SeedableRng};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tn_types::{BlsKeypair, TaskManager};

    /// Coverage counts current members once and follows the admission cache through recovery.
    #[tokio::test]
    async fn committee_convergence_submit_coverage() -> eyre::Result<()> {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let forwarder = test_forwarder();
        let other_worker = test_forwarder();
        let [member, missing, refused, departed] = [201, 202, 203, 204].map(test_key);
        let members = HashSet::from([member, missing, refused]);
        let rpc = test_rpc("https://validator.example.com:8545/")?;
        let second = test_rpc("https://second.example.com:8545/")?;
        let private = test_rpc("http://127.0.0.1:8545/")?;
        // The debugging recorder drains every gauge; assertions share one state snapshot.
        let observations = std::cell::RefCell::new(snapshotter.snapshot().into_vec());
        let refresh = || *observations.borrow_mut() = snapshotter.snapshot().into_vec();
        let gauge = |name: &str, network: &str| {
            observations.borrow().iter().find_map(|(key, _, _, value)| {
                (key.key().name() == name
                    && key.key().labels().count() == 1
                    && key
                        .key()
                        .labels()
                        .all(|label| label.key() == "network" && label.value() == network))
                .then_some(value)
                .and_then(|value| match value {
                    DebugValue::Gauge(value) => Some(value.0),
                    DebugValue::Counter(_) | DebugValue::Histogram(_) => None,
                })
            })
        };
        metrics::with_local_recorder(&recorder, || {
            forwarder.clear_submit_coverage(0);
            refresh();
            assert_eq!(gauge("tn_worker_submit_observed_timestamp_seconds", "worker-0"), Some(0.0));
            // Cache an old URL, then omit it from the authoritative snapshot.
            forwarder.cached_providers(&[(departed, rpc.clone())]);
            forwarder.observe_submit_coverage(0, &members, &[], &[]);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(0.0));
            let advertised = [
                (member, rpc.clone()),
                (member, second.clone()),
                (refused, private),
                (departed, rpc.clone()),
            ];
            forwarder.observe_submit_coverage(0, &members, &advertised, &advertised);
            refresh();
            assert_eq!(gauge("tn_worker_submit_expected_members", "worker-0"), Some(3.0));
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(1.0));
            other_worker.observe_submit_coverage(1, &HashSet::from([missing]), &[], &[]);
            refresh();
            assert_eq!(gauge("tn_worker_submit_expected_members", "worker-1"), Some(1.0));
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-1"), Some(0.0));
            forwarder
                .cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .demote_endpoint(second.http.as_str());
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(1.0));
            // A refresh while demoted must retain enough consumer state to observe recovery.
            let advertised = [(member, second.clone())];
            forwarder.observe_submit_coverage(0, &members, &advertised, &advertised);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(0.0));
            // Losing record freshness must not retire an endpoint's advertised cooldown.
            forwarder.observe_submit_coverage(0, &members, &[], &advertised);
            assert!(forwarder.cached_providers(&advertised).is_empty());
            forwarder.observe_submit_coverage(0, &members, &advertised, &advertised);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(0.0));
            forwarder
                .cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .recover_endpoint(second.http.as_str());
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(1.0));
            // A paused endpoint is not usable until its pause ends. The other member's endpoint
            // stays, since a gauge nothing has set again also reads zero.
            let advertised = [(member, second.clone()), (missing, rpc.clone())];
            forwarder.observe_submit_coverage(0, &members, &advertised, &advertised);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(2.0));
            lock(&forwarder.cache).pause_endpoint(second.http.as_str(), Instant::now(), None);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(1.0));
            lock(&forwarder.cache).busy.values_mut().for_each(|pause| pause.until = Instant::now());
            lock(&forwarder.cache).resume_endpoint(second.http.as_str(), Instant::now());
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(2.0));
            let advertised = [(member, rpc.clone()), (missing, rpc.clone()), (refused, rpc)];
            forwarder.observe_submit_coverage(0, &members, &advertised, &advertised);
            refresh();
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(3.0));
            // Rotation removes departed identities even if their URL is supplied again.
            let advertised = [(member, second)];
            forwarder.observe_submit_coverage(
                0,
                &HashSet::from([missing]),
                &advertised,
                &advertised,
            );
            refresh();
            assert_eq!(gauge("tn_worker_submit_expected_members", "worker-0"), Some(1.0));
            assert_eq!(gauge("tn_worker_submit_usable_members", "worker-0"), Some(0.0));
            forwarder.clear_submit_coverage(0);
            refresh();
            assert_eq!(gauge("tn_worker_submit_expected_members", "worker-0"), Some(0.0));
            assert_eq!(gauge("tn_worker_submit_observed_timestamp_seconds", "worker-0"), Some(0.0));
        });
        Ok(())
    }

    /// A reason at the cap passes through untouched.
    #[test]
    fn clamp_reason_keeps_short_reasons() {
        let reason = "a".repeat(MAX_REASON_BYTES);
        assert_eq!(clamp_reason(reason.clone()), reason);
    }

    /// An oversized reason is cut on a `char` boundary and says how much it dropped.
    #[test]
    fn clamp_reason_truncates_on_a_char_boundary() {
        // Multi-byte scalars straddle the cap, so a byte-index cut would split one.
        let reason = format!("{}XYZW", "\u{1d54f}".repeat(MAX_REASON_BYTES / 4));
        let clamped = clamp_reason(reason.clone());
        let kept = clamped.split(" [truncated").next().unwrap_or_default();
        assert!(kept.len() <= MAX_REASON_BYTES);
        assert!(reason.starts_with(kept));
        assert!(clamped.contains("[truncated 4 of"));
    }

    /// A remote rejection message reaches the `Rejected` reason bounded, not verbatim.
    #[test]
    fn classify_server_error_bounds_remote_reasons() {
        let huge = "x".repeat(1024 * 1024);
        let reason = match classify_server_error(3, huge) {
            Disposition::Rejected(reason) => reason,
            Disposition::Delivered
            | Disposition::TryNext(_)
            | Disposition::Unjudged(_)
            | Disposition::Busy { .. }
            | Disposition::Unreachable(_) => String::new(),
        };
        assert!(!reason.is_empty());
        assert!(reason.len() <= MAX_REASON_BYTES + 64, "reason kept {} bytes", reason.len());
    }

    /// An HTTP-error transport reason, whose `Display` embeds the response body, is bounded.
    #[test]
    fn classify_error_bounds_transport_reasons() {
        let err = TransportErrorKind::http_error(500, "x".repeat(1024 * 1024));
        let reason = match classify_error(err) {
            Disposition::Unreachable(reason) => reason,
            Disposition::Delivered
            | Disposition::Rejected(_)
            | Disposition::TryNext(_)
            | Disposition::Unjudged(_)
            | Disposition::Busy { .. } => String::new(),
        };
        assert!(!reason.is_empty());
        assert!(reason.len() <= MAX_REASON_BYTES + 64, "reason kept {} bytes", reason.len());
    }

    /// What the walk makes of one HTTP answer with this status line, further header lines and
    /// body.
    async fn disposition_of(status: &str, body: &str) -> eyre::Result<Disposition> {
        let url = serve_one_response(http_response(status, body)).await?;
        let outcome = capped_provider(url).get_block_number().await;
        Ok(outcome.map_or_else(classify_error, |_| Disposition::Delivered))
    }

    /// HTTP 429 and 503 mean busy whatever the body says; every other HTTP error stays a failure
    /// to reach the validator, whose own answers all carry status 200.
    #[tokio::test]
    async fn only_the_status_makes_an_answer_busy() -> eyre::Result<()> {
        let body = r#"{"jsonrpc":"2.0","id":0,"error":{"code":-32000,"message":"no upstream"}}"#;
        for status in ["429 Too Many Requests", "503 Service Unavailable"] {
            for body in [body, "", "plain text"] {
                let disposition = disposition_of(status, body).await?;
                assert!(
                    matches!(disposition, Disposition::Busy { retry_after: None, .. }),
                    "{status}: {disposition:?}"
                );
            }
        }
        for status in ["400 A", "403 A", "404 A", "413 A", "500 A", "502 A", "504 A"] {
            let disposition = disposition_of(status, body).await?;
            assert!(
                matches!(disposition, Disposition::Unreachable(_)),
                "{status}: {disposition:?}"
            );
        }
        Ok(())
    }

    /// The wait a busy answer asks for reaches the walk when it is a number of seconds. A date, or
    /// anything else, counts as no header.
    #[tokio::test]
    async fn a_busy_answer_carries_its_retry_after() -> eyre::Result<()> {
        for (header, seconds) in [
            ("retry-after: 1", Some(1)),
            ("Retry-After:  60 ", Some(60)),
            ("retry-after: 0", Some(0)),
            ("retry-after: Wed, 21 Oct 2026 07:28:00 GMT", None),
            ("retry-after: -1", None),
            ("retry-after: 99999999999999999999999", None),
            ("retry-after:", None),
            ("x-other: 7", None),
        ] {
            for status in ["429 Too Many Requests", "503 Service Unavailable"] {
                let disposition = disposition_of(&format!("{status}\r\n{header}"), "").await?;
                let asked = seconds.map(Duration::from_secs);
                assert!(
                    matches!(disposition, Disposition::Busy { retry_after, .. } if retry_after == asked),
                    "{status} {header}: {disposition:?}"
                );
            }
        }
        Ok(())
    }

    /// Chunks up to the cap accumulate; the first chunk that would push past it aborts.
    #[tokio::test]
    async fn collect_capped_bounds_the_body() {
        let chunk = || Ok::<_, TransportError>(vec![0u8; 16 * 1024]);
        let under = futures::stream::iter((0..4).map(|_| chunk()));
        let body = collect_capped(under).await;
        assert_eq!(body.map(|body| body.len()).unwrap_or(0), MAX_FORWARD_RESPONSE_BYTES);

        let over = futures::stream::iter((0..5).map(|_| chunk()));
        assert!(collect_capped(over).await.is_err());
    }

    /// Serve one canned HTTP response on a loopback socket, then drain the connection.
    ///
    /// Draining until the client hangs up (instead of closing right after the write) keeps
    /// the socket alive while reqwest finishes sending the request, so the test never races
    /// a reset against the response read.
    async fn serve_one_response(response: String) -> eyre::Result<Url> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::spawn(async move {
            let served = async {
                use tokio::io::AsyncWriteExt as _;
                let (mut socket, _) = listener.accept().await?;
                let (mut reader, mut writer) = socket.split();
                writer.write_all(response.as_bytes()).await?;
                tokio::io::copy(&mut reader, &mut tokio::io::sink()).await
            };
            served.await.ok();
        });
        Ok(format!("http://{addr}/").parse()?)
    }

    /// Wrap a JSON-RPC body in a minimal HTTP/1.1 response.
    fn http_response(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    /// The capped transport is a working JSON-RPC transport for responses under the cap.
    #[tokio::test]
    async fn capped_provider_round_trips_a_small_response() -> eyre::Result<()> {
        let body = r#"{"jsonrpc":"2.0","id":0,"result":"0x10"}"#;
        let url = serve_one_response(http_response("200 OK", body)).await?;
        let number = capped_provider(url).get_block_number().await?;
        assert_eq!(number, 0x10);
        Ok(())
    }

    /// A JSON-RPC error object in a small response still classifies: the cap changes the
    /// outcome only for oversized bodies, not for verdicts.
    #[tokio::test]
    async fn capped_provider_preserves_rpc_error_verdicts() -> eyre::Result<()> {
        let body = r#"{"jsonrpc":"2.0","id":0,"error":{"code":-32000,"message":"already known"}}"#;
        let url = serve_one_response(http_response("200 OK", body)).await?;
        let disposition =
            capped_provider(url).get_block_number().await.map_or_else(classify_error, |number| {
                Disposition::TryNext(format!("unexpected success: {number}"))
            });
        assert_eq!(disposition, Disposition::Delivered);
        Ok(())
    }

    /// A response past the cap is refused as a transport error instead of buffered whole.
    #[tokio::test]
    async fn capped_provider_refuses_an_oversized_response() -> eyre::Result<()> {
        let body = "x".repeat(MAX_FORWARD_RESPONSE_BYTES + 1);
        let url = serve_one_response(http_response("200 OK", &body)).await?;
        let outcome = capped_provider(url).get_block_number().await;
        let reason = outcome.err().map(|err| err.to_string()).unwrap_or_default();
        assert!(reason.contains("forward cap"), "unexpected outcome: {reason}");
        Ok(())
    }

    /// A forwarder under the shipped default: only public hosts may be dialed.
    fn test_forwarder() -> WorkerRpcForwarder {
        test_forwarder_with(ForwardTargetPolicy::PublicOnly)
    }

    fn test_forwarder_with(policy: ForwardTargetPolicy) -> WorkerRpcForwarder {
        // Leak the manager: a dropped TaskManager latches its one-shot shutdown,
        // which would cancel any task later spawned through the spawner.
        WorkerRpcForwarder::new(
            Box::leak(Box::new(TaskManager::default())).get_spawner(),
            policy,
            None,
        )
    }

    /// [`MAX_CONCURRENT_FORWARDS`] as the width the semaphore API wants.
    fn max_permits() -> u32 {
        u32::try_from(MAX_CONCURRENT_FORWARDS).unwrap_or(u32::MAX)
    }

    /// An endpoint that completes the TCP handshake and then never answers.
    ///
    /// This is the condition the batch budget exists for: a refused connection fails fast and
    /// costs nothing, so only an endpoint that accepts and hangs makes a forward spend its
    /// budget. Accepted connections are held for the life of the process; the collect never
    /// finishes, which is what keeps them open. `map_while` is what ends the accept loop on a
    /// persistent accept failure (say EMFILE once enough sockets are held): `incoming()` yields
    /// `Err` repeatedly in that state, and a plain `flatten` would swallow every one and leave
    /// this thread busy-spinning for the rest of the process.
    fn blackhole_endpoint() -> eyre::Result<String> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        std::thread::spawn(move || {
            let _held: Vec<std::net::TcpStream> =
                listener.incoming().map_while(Result::ok).collect();
        });
        Ok(format!("http://{addr}"))
    }

    /// JSON-RPC success payload for a scripted endpoint: a well-formed
    /// `eth_sendRawTransaction` result (a transaction hash), which alloy deserializes as a
    /// delivery.
    const DELIVERY_BODY: &str = r#"{"jsonrpc":"2.0","id":__ID__,"result":"0x0000000000000000000000000000000000000000000000000000000000000000"}"#;

    /// An "already known" reply is also an acceptance that a censoring validator can fabricate.
    const ALREADY_KNOWN_BODY: &str =
        r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32000,"message":"already known"}}"#;

    /// JSON-RPC considered-rejection payload: reth's shape for a verdict on the transaction
    /// itself, which `classify_server_error` maps to [`Disposition::Rejected`].
    const REJECTION_BODY: &str =
        r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32000,"message":"nonce too low"}}"#;

    /// JSON-RPC full-pool payload: the validator could not judge the transaction, so
    /// `classify_server_error` maps it to [`Disposition::Unjudged`].
    const TRANSIENT_BODY: &str =
        r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32003,"message":"txpool is full"}}"#;

    /// JSON-RPC node-local refusal payload: the transaction is below that operator's minimum fee,
    /// which `classify_server_error` maps to [`Disposition::TryNext`].
    const UNDERPRICED_BODY: &str = r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32000,"message":"transaction underpriced"}}"#;

    /// The `content-length` a request's head promises, `None` when the header is absent.
    fn content_length(head: &str) -> Option<usize> {
        head.lines().find_map(|line| {
            line.split_once(':').and_then(|(name, value)| {
                name.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse().ok())
                    .flatten()
            })
        })
    }

    /// The JSON-RPC id of `request`, `"0"` if none is found.
    ///
    /// A canned response must echo the request's id, or alloy treats it as an unsolicited
    /// message and fails the call as a transport error, which would turn every scripted
    /// verdict into [`Disposition::TryNext`].
    fn request_id(request: &str) -> String {
        request
            .split_once("\"id\":")
            .map(|(_, rest)| {
                rest.trim_start().chars().take_while(char::is_ascii_digit).collect::<String>()
            })
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| "0".to_string())
    }

    /// Read one HTTP request off `stream`: headers, then as much body as `content-length`
    /// promises. Stops with whatever has arrived on connection close or a read error.
    fn read_http_request(stream: &mut std::net::TcpStream) -> String {
        use std::{io::Read as _, ops::ControlFlow};
        // At most 64 KiB of request: far above what one `eth_sendRawTransaction` POST needs,
        // and a hard stop so a runaway peer cannot spin this fixture thread forever.
        let outcome = (0_usize..64).try_fold(Vec::new(), |raw, _read_attempt| {
            let mut chunk = [0_u8; 1024];
            stream.read(&mut chunk).ok().filter(|count| *count > 0).map_or(
                // EOF or a read error: answer with whatever has arrived.
                ControlFlow::Break(raw.clone()),
                |count| {
                    let grown = [raw.as_slice(), &chunk[..count]].concat();
                    let text = String::from_utf8_lossy(&grown);
                    let complete = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                        content_length(head).is_none_or(|length| body.len() >= length)
                    });
                    if complete {
                        ControlFlow::Break(grown)
                    } else {
                        ControlFlow::Continue(grown)
                    }
                },
            )
        });
        let raw = match outcome {
            ControlFlow::Break(raw) | ControlFlow::Continue(raw) => raw,
        };
        String::from_utf8_lossy(&raw).into_owned()
    }

    /// Serve one HTTP request on `stream` with `status` and the canned JSON-RPC `payload`,
    /// echoing the request's id, then close the connection.
    fn serve_one(
        mut stream: std::net::TcpStream,
        status: &str,
        payload: &str,
    ) -> std::io::Result<()> {
        use std::io::Write as _;
        let request = read_http_request(&mut stream);
        let body = payload.replace("__ID__", &request_id(&request));
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: \
             {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes())
    }

    /// An endpoint that answers every request with the canned JSON-RPC `payload` and counts
    /// the requests it serves.
    ///
    /// Every response closes its connection, so alloy re-dials per call and `hits` counts
    /// exactly the `eth_sendRawTransaction` attempts this validator's endpoint received.
    fn scripted_endpoint(
        payload: impl Into<String>,
        hits: Arc<AtomicUsize>,
    ) -> eyre::Result<String> {
        scripted_status_endpoint("200 OK", payload, hits)
    }

    /// [`scripted_endpoint`], answering with the HTTP `status` line given.
    fn scripted_status_endpoint(
        status: &'static str,
        payload: impl Into<String>,
        hits: Arc<AtomicUsize>,
    ) -> eyre::Result<String> {
        scripted_answers(vec![(status, payload.into())], hits)
    }

    /// An endpoint that gives one of `answers`, each an HTTP status line and a payload, per
    /// request in order, and then the last one for good.
    fn scripted_answers(
        answers: Vec<(&'static str, String)>,
        hits: Arc<AtomicUsize>,
    ) -> eyre::Result<String> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        std::thread::spawn(move || {
            listener.incoming().map_while(Result::ok).for_each(|stream| {
                let request = hits.fetch_add(1, Ordering::SeqCst);
                if let Some((status, payload)) = answers.get(request).or(answers.last()) {
                    let _ = serve_one(stream, status, payload);
                }
            });
        });
        Ok(format!("http://{addr}"))
    }

    /// The provider-map shape the walk takes: each validator key with its endpoint URL and
    /// provider attached, as [`WorkerRpcForwarder::cached_providers`] builds it.
    type ScriptedProviders = BTreeMap<BlsPublicKey, (String, RootProvider)>;

    /// Providers for `endpoints`, keyed `test_key(1)`, `test_key(2)`, ... in order, plus the
    /// matching walk order for [`walk_fallback_chain`].
    fn scripted_chain(
        endpoints: &[String],
    ) -> eyre::Result<(Vec<BlsPublicKey>, ScriptedProviders)> {
        let keys: Vec<BlsPublicKey> =
            (1_u8..).zip(endpoints).map(|(seed, _)| test_key(seed)).collect();
        let providers: Result<BTreeMap<_, _>, _> = keys
            .iter()
            .zip(endpoints)
            .map(|(key, url)| {
                url.parse().map(|parsed: Url| (*key, (parsed.to_string(), capped_provider(parsed))))
            })
            .collect();
        providers.map(|providers| (keys, providers)).map_err(Into::into)
    }

    /// An endpoint that answers every `eth_sendRawTransaction` with success and counts its
    /// hits: [`scripted_endpoint`] with the delivery payload, the shape the rotation test
    /// reads, since which endpoint absorbed a forward is otherwise invisible from outside
    /// the task.
    fn counting_ok_endpoint() -> eyre::Result<(String, Arc<AtomicUsize>)> {
        let hits = Arc::new(AtomicUsize::new(0));
        scripted_endpoint(DELIVERY_BODY, Arc::clone(&hits)).map(|url| (url, hits))
    }

    /// One recorder capture. [`metrics_util::debugging::Snapshotter::snapshot`] drains the
    /// accumulated values with it, so each test takes exactly one snapshot after its recorded
    /// scope ends and every lookup below reads that capture; a second snapshot would read
    /// zeros.
    type Snapshot = Vec<(
        metrics_util::CompositeKey,
        Option<metrics::Unit>,
        Option<metrics::SharedString>,
        DebugValue,
    )>;

    /// Read one counter out of a recorder snapshot, `None` if the series is not registered.
    fn counter(snapshot: &Snapshot, name: &str) -> Option<u64> {
        snapshot.iter().find_map(|(key, _, _, value)| {
            (key.key().name() == name).then_some(value).and_then(|value| match value {
                DebugValue::Counter(count) => Some(*count),
                DebugValue::Gauge(_) | DebugValue::Histogram(_) => None,
            })
        })
    }

    /// The dropped-transactions counter for one `reason`, `None` if that series is absent.
    ///
    /// [`counter`] cannot serve here: every reason shares the metric name, so a name-only
    /// lookup returns whichever series the snapshot happens to list first.
    fn dropped_counter(snapshot: &Snapshot, reason: &str) -> Option<u64> {
        snapshot.iter().find_map(|(key, _, _, value)| {
            (key.key().name() == "tn_reth.forwarded_txns_dropped_total"
                && key.key().labels().any(|l| l.key() == "reason" && l.value() == reason))
            .then_some(value)
            .and_then(|value| match value {
                DebugValue::Counter(count) => Some(*count),
                DebugValue::Gauge(_) | DebugValue::Histogram(_) => None,
            })
        })
    }

    fn test_key(seed: u8) -> BlsPublicKey {
        *BlsKeypair::generate(&mut StdRng::from_seed([seed; 32])).public()
    }

    fn test_rpc(url: &str) -> eyre::Result<RpcInfo> {
        Ok(RpcInfo { http: url.parse()?, ws: None })
    }

    fn cached_urls(forwarder: &WorkerRpcForwarder) -> Vec<String> {
        forwarder
            .cache
            .lock()
            .map(|cache| cache.providers.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn refused_urls(forwarder: &WorkerRpcForwarder) -> Vec<String> {
        forwarder
            .cache
            .lock()
            .map(|cache| cache.refused.iter().cloned().collect())
            .unwrap_or_default()
    }

    fn demoted_urls(forwarder: &WorkerRpcForwarder) -> Vec<String> {
        forwarder
            .cache
            .lock()
            .map(|cache| cache.unreachable.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Refuse `url` under the default policy, or fail with the URL that slipped through.
    fn refusal(url: &str) -> eyre::Result<RefusedTarget> {
        let parsed: Url = url.parse()?;
        ForwardTargetPolicy::PublicOnly
            .check(&parsed)
            .err()
            .ok_or_else(|| eyre::eyre!("{url} was accepted as a dial target but must be refused"))
    }

    #[test]
    fn cached_providers_resolves_every_advertised_endpoint() -> eyre::Result<()> {
        // Public hosts: the loopback fixtures this test used before are refused by the default
        // policy, and cache mechanics are what is under test here.
        let forwarder = test_forwarder();
        let rpcs = vec![
            (test_key(1), test_rpc("http://validator-one.example.com:8545")?),
            (test_key(2), test_rpc("http://validator-two.example.com:8546")?),
        ];

        let resolved = forwarder.cached_providers(&rpcs);

        assert_eq!(resolved.len(), 2);
        assert_eq!(cached_urls(&forwarder).len(), 2);
        Ok(())
    }

    #[test]
    fn cached_providers_reuses_cache_and_evicts_stale_endpoints() -> eyre::Result<()> {
        let forwarder = test_forwarder();
        let live = (test_key(1), test_rpc("http://validator-one.example.com:8545")?);
        let stale = (test_key(2), test_rpc("http://validator-two.example.com:8546")?);
        let first = forwarder.cached_providers(&[live.clone(), stale]);
        assert_eq!(first.len(), 2);

        // A repeat advertisement resolves from the cache without growing it; the endpoint
        // that is no longer advertised is evicted.
        let second = forwarder.cached_providers(&[live]);

        assert_eq!(second.len(), 1);
        assert_eq!(
            cached_urls(&forwarder),
            vec!["http://validator-one.example.com:8545/".to_string()]
        );
        Ok(())
    }

    /// The per-transaction budget is clamped to what is left of the batch budget, and runs out
    /// with it. This is what makes a task's lifetime a constant instead of a per-batch quantity.
    #[test]
    fn next_txn_budget_clamps_to_the_batch_deadline_then_ends_the_batch() {
        let now = Instant::now();

        // A whole batch budget left: a transaction still gets only its own budget.
        assert_eq!(next_txn_budget(now + FORWARD_BATCH_BUDGET, now), Some(FORWARD_TX_BUDGET));
        // Less than one transaction's budget left: clamped, so the last transaction a batch
        // attempts cannot carry its task past the batch deadline.
        let sliver = FORWARD_TX_BUDGET / 3;
        assert_eq!(next_txn_budget(now + sliver, now), Some(sliver));
        // At the deadline, and past it: no budget, which is how the batch stops.
        assert_eq!(next_txn_budget(now, now), None);
        assert_eq!(next_txn_budget(now, now + FORWARD_TX_BUDGET), None);
    }

    /// With every permit in flight, an arriving batch is dropped at the door.
    ///
    /// The bound has to be on live forwards rather than on arrival rate, because arrival rate is
    /// set by inbound transaction volume and completion rate by remote endpoints. Neither is
    /// this node's to control, so nothing couples them but this.
    #[test]
    fn forward_txns_sheds_a_batch_when_every_permit_is_in_flight() -> eyre::Result<()> {
        let forwarder = test_forwarder();
        // A public-host fixture: this test never dials (no permit is free), and the default
        // policy must admit the endpoint so the batch reaches admission at all.
        let rpcs = vec![(test_key(1), test_rpc("http://validator-one.example.com:8545")?)];
        // Stand in for `MAX_CONCURRENT_FORWARDS` forwards already running.
        let _in_flight =
            Arc::clone(&forwarder.forwards_in_flight).try_acquire_many_owned(max_permits())?;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs);
        });
        let snapshot = snapshotter.snapshot().into_vec();

        // No permit was free, so none was taken, and the shed is visible as a counter rather
        // than only as a log line - at batch grain and, since #1133, at transaction grain
        // against the queued denominator.
        assert_eq!(forwarder.forwards_in_flight.available_permits(), 0);
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_batches_shed_total"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_queued_total"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "batch_shed"), Some(1));
        Ok(())
    }

    /// A batch that reaches the forwarder with an empty committee is dropped without a warn by
    /// design; the reason-labeled counter is what keeps the loss visible (issue #1133).
    #[test]
    fn forward_txns_counts_a_batch_with_no_committee_as_dropped() -> eyre::Result<()> {
        let rpcs = vec![(test_key(1), test_rpc("http://validator-one.example.com:8545")?)];

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // Built inside the recorder scope so `ForwarderMetrics::init` registers every series
        // with this recorder; the zero assertions below read those registrations.
        let forwarder = metrics::with_local_recorder(&recorder, || {
            let forwarder = test_forwarder();
            forwarder.forward_txns(vec![vec![0_u8; 32], vec![1_u8; 32]], vec![], rpcs);
            forwarder
        });
        let snapshot = snapshotter.snapshot().into_vec();

        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_queued_total"), Some(2));
        assert_eq!(dropped_counter(&snapshot, "empty_committee"), Some(2));
        assert_eq!(dropped_counter(&snapshot, "no_usable_endpoint"), Some(0));
        // Dropped at the routing check: no forward task was ever spawned.
        assert_eq!(forwarder.forwards_in_flight.available_permits(), MAX_CONCURRENT_FORWARDS);
        Ok(())
    }

    /// A committee is present but nobody advertised an endpoint: the same routing dead end
    /// as an empty committee, counted under the same reason.
    #[test]
    fn forward_txns_counts_a_batch_with_no_advertised_endpoint_as_dropped() -> eyre::Result<()> {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let forwarder = metrics::with_local_recorder(&recorder, || {
            let forwarder = test_forwarder();
            forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], vec![]);
            forwarder
        });
        let snapshot = snapshotter.snapshot().into_vec();

        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_queued_total"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "empty_committee"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "no_usable_endpoint"), Some(0));
        assert_eq!(forwarder.forwards_in_flight.available_permits(), MAX_CONCURRENT_FORWARDS);
        Ok(())
    }

    /// Endpoints were advertised but the policy refused every one: the batch is dropped and
    /// the drop is counted under its own reason, apart from the empty-committee no-op.
    #[test]
    fn forward_txns_counts_a_batch_with_no_usable_endpoint_as_dropped() -> eyre::Result<()> {
        // The shipped default policy refuses the loopback advertisement, so the committee is
        // present but no endpoint resolves to a provider.
        let rpcs = vec![(test_key(1), test_rpc("http://127.0.0.1:8545")?)];

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let forwarder = metrics::with_local_recorder(&recorder, || {
            let forwarder = test_forwarder();
            forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs);
            forwarder
        });
        let snapshot = snapshotter.snapshot().into_vec();

        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_queued_total"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "no_usable_endpoint"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "empty_committee"), Some(0));
        assert_eq!(forwarder.forwards_in_flight.available_permits(), MAX_CONCURRENT_FORWARDS);
        Ok(())
    }

    /// A forward takes exactly one permit before it is spawned and returns it when the task
    /// ends, so capacity tracks forwards that are actually running.
    #[tokio::test]
    async fn forward_txns_holds_one_permit_for_the_life_of_the_task() -> eyre::Result<()> {
        // A port with nothing behind it: the forward fails fast, so the task ends promptly.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = closed.local_addr()?;
        drop(closed);

        // The manager outlives the forward: dropping it would shut the spawned task down and
        // release the permit for the wrong reason.
        let manager = TaskManager::default();
        // `AllowPrivate`: the fixture endpoint is a loopback socket, which the shipped default
        // policy would refuse before the admission control under test was ever reached.
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::AllowPrivate, None);
        let rpcs = vec![(test_key(1), test_rpc(&format!("http://{addr}"))?)];
        forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs);

        // The spawned task has not been polled yet, so the permit it holds is observable here.
        assert_eq!(forwarder.forwards_in_flight.available_permits(), MAX_CONCURRENT_FORWARDS - 1);

        // Draining every permit can only complete once the task has dropped the one it took.
        let drained = timeout(
            Duration::from_secs(30),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await;
        assert!(drained.is_ok(), "forward task never released its permit");
        Ok(())
    }

    /// A batch stops at [`FORWARD_BATCH_BUDGET`] instead of paying one budget per transaction.
    ///
    /// Every advertised slot hides behind its own blackholed endpoint, so each transaction
    /// burns a fresh fallback chain of accept-and-hang sends. (Distinct endpoints matter
    /// since issue #1145: demotion retires an endpoint after its first hung send, so a single
    /// shared endpoint would cost one send timeout for the whole batch and the ceiling under
    /// test would never bind.) Twenty transactions is five minutes of work, and without a
    /// per-task ceiling the task would live for all of it with the batch's bytes pinned. Time
    /// is virtual here, so the test measures that shape without waiting for it.
    #[tokio::test(start_paused = true)]
    async fn forward_txns_abandons_the_rest_of_a_batch_at_the_batch_budget() -> eyre::Result<()> {
        let manager = TaskManager::default();
        // `AllowPrivate`: the fixture endpoints are loopback sockets, which the shipped default
        // policy would refuse before the admission control under test was ever reached.
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::AllowPrivate, None);
        // Enough distinct endpoints that demotion cannot drain the pool of undialed targets
        // before the batch budget binds: the budget covers eight full transaction chains, and
        // each chain demotes at most three endpoints.
        let slots: Vec<BlsPublicKey> = (1..=30_u8).map(test_key).collect();
        let rpcs = slots
            .iter()
            .map(|key| {
                blackhole_endpoint().and_then(|endpoint| test_rpc(&endpoint).map(|rpc| (*key, rpc)))
            })
            .collect::<eyre::Result<Vec<_>>>()?;

        let start = Instant::now();
        forwarder.forward_txns(vec![vec![0_u8; 32]; 20], slots, rpcs);
        let drained = timeout(
            Duration::from_secs(3600),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await;
        assert!(drained.is_ok(), "forward task was still running an hour in");

        // Positive control: the budget has to be what stopped the batch. If the endpoint had
        // failed fast instead of hanging, the batch would finish in no time and the ceiling
        // below would hold vacuously.
        let elapsed = start.elapsed();
        assert!(
            elapsed >= FORWARD_BATCH_BUDGET,
            "batch finished in {elapsed:?}, so the budget was never the binding limit"
        );
        assert!(
            elapsed <= FORWARD_BATCH_BUDGET + FORWARD_TX_BUDGET,
            "batch ran {elapsed:?}, past its {FORWARD_BATCH_BUDGET:?} budget"
        );
        Ok(())
    }

    /// A first considered rejection no longer decides a transaction's fate on its own: a
    /// later delivery overrides it, and the override is visible as a counter (issue #1167).
    ///
    /// This is the issue's attack: a byzantine owning validator fabricates a rejection to
    /// censor the sender's account. The fallback validator must still be consulted, and its
    /// delivery must win.
    #[test]
    fn a_lone_rejection_is_overridden_by_a_later_delivery() -> eyre::Result<()> {
        let owner_hits = Arc::new(AtomicUsize::new(0));
        let fallback_hits = Arc::new(AtomicUsize::new(0));
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::clone(&owner_hits))?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&fallback_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;

        // A local recorder, with the walk block_on-driven inside its scope: the recorder is
        // thread-local, so the override counter must be incremented on this thread.
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let outcome = metrics::with_local_recorder(&recorder, || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().map(|runtime| {
                runtime.block_on(walk_fallback_chain(
                    &[0_u8; 32],
                    keys.iter().cloned(),
                    &providers,
                    &Mutex::new(None),
                    &Mutex::new(SkippedEndpoints::default()),
                    &Mutex::new(EndpointCache::default()),
                ))
            })
        })?;
        let snapshot = snapshotter.snapshot().into_vec();

        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        assert_eq!(owner_hits.load(Ordering::SeqCst), 1);
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 1);
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_rejections_overridden_total"), Some(1));
        Ok(())
    }

    /// Two independent considered rejections end the walk without delivery: the second
    /// verdict is the confirmation, and no validator after it is dialed.
    ///
    /// The polarity control for the override test: an accepting validator sits third in the
    /// order, and a confirmed rejection must stop the walk before reaching it.
    #[tokio::test]
    async fn a_second_rejection_confirms_and_stops_the_walk() -> eyre::Result<()> {
        let untouched_hits = Arc::new(AtomicUsize::new(0));
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&untouched_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;

        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().cloned(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        assert_eq!(outcome, ForwardOutcome::Rejected("code -32000: nonce too low".to_string()));
        assert_eq!(untouched_hits.load(Ordering::SeqCst), 0);
        Ok(())
    }

    /// One rejection with nothing after it but an unreachable endpoint: the sole verdict
    /// stands, and the endpoint-local failure neither confirms nor erases it.
    ///
    /// An unreachable endpoint is demoted at the failure, so the next walk would not dial it
    /// either; unlike a validator that could not judge the transaction, it does not leave the
    /// rejection without a verdict (contrast [`a_rejection_among_full_pools_is_unconfirmed`]).
    #[tokio::test]
    async fn a_sole_unconfirmed_rejection_still_stands() -> eyre::Result<()> {
        // A port with nothing behind it: the fallback fails fast as an endpoint problem.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = closed.local_addr()?;
        drop(closed);
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            format!("http://{addr}"),
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;

        let held = Mutex::new(None);
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().cloned(),
            &providers,
            &held,
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        assert_eq!(outcome, ForwardOutcome::Rejected("code -32000: nonce too low".to_string()));
        // The verdict was also banked for the caller: a budget cutting this walk short would
        // read the same rejection back instead of erasing it.
        assert_eq!(
            *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
            Some(HeldVerdict::Rejected {
                validator: Box::new(test_key(1)),
                reason: "code -32000: nonce too low".to_string(),
                unjudged_seen: false,
            })
        );
        Ok(())
    }

    /// One validator rejects and every other validator answers that its pool is full: the
    /// rejection is no verdict, wherever the full pools sit in the walk, and the held mirror a
    /// budget cut would read says the same.
    ///
    /// This is the gap that let a single `-32000` decide while every honest pool was full: the
    /// rejecting validator might be byzantine, or honest and serving from an inactive worker.
    #[tokio::test]
    async fn a_rejection_among_full_pools_is_unconfirmed() -> eyre::Result<()> {
        let orders = [
            [REJECTION_BODY, TRANSIENT_BODY, TRANSIENT_BODY],
            [TRANSIENT_BODY, REJECTION_BODY, TRANSIENT_BODY],
            [TRANSIENT_BODY, TRANSIENT_BODY, REJECTION_BODY],
        ];
        for bodies in orders {
            let hits: [Arc<AtomicUsize>; 3] = Default::default();
            let endpoints = bodies
                .iter()
                .zip(&hits)
                .map(|(body, hits)| scripted_endpoint(*body, Arc::clone(hits)))
                .collect::<eyre::Result<Vec<_>>>()?;
            let (keys, providers) = scripted_chain(&endpoints)?;
            let held = Mutex::new(None);

            let outcome = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().copied(),
                &providers,
                &held,
                &Mutex::new(SkippedEndpoints::default()),
                &Mutex::new(EndpointCache::default()),
            )
            .await;

            assert_eq!(
                outcome,
                ForwardOutcome::Unconfirmed("code -32000: nonce too low".to_string()),
                "walk order {bodies:?}"
            );
            assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == 1));
            assert!(matches!(
                *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
                Some(HeldVerdict::Rejected { unjudged_seen: true, .. })
            ));
        }
        Ok(())
    }

    /// One validator rejects and every other validator refuses the transaction for a node-local
    /// reason: those validators judged it and would refuse it again, so the lone rejection
    /// stands wherever it sits in the walk, and the held mirror says the same.
    #[tokio::test]
    async fn a_rejection_among_node_local_refusals_stands() -> eyre::Result<()> {
        let orders = [
            [REJECTION_BODY, UNDERPRICED_BODY, UNDERPRICED_BODY],
            [UNDERPRICED_BODY, REJECTION_BODY, UNDERPRICED_BODY],
            [UNDERPRICED_BODY, UNDERPRICED_BODY, REJECTION_BODY],
        ];
        for bodies in orders {
            let hits: [Arc<AtomicUsize>; 3] = Default::default();
            let endpoints = bodies
                .iter()
                .zip(&hits)
                .map(|(body, hits)| scripted_endpoint(*body, Arc::clone(hits)))
                .collect::<eyre::Result<Vec<_>>>()?;
            let (keys, providers) = scripted_chain(&endpoints)?;
            let held = Mutex::new(None);

            let outcome = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().copied(),
                &providers,
                &held,
                &Mutex::new(SkippedEndpoints::default()),
                &Mutex::new(EndpointCache::default()),
            )
            .await;

            assert_eq!(
                outcome,
                ForwardOutcome::Rejected("code -32000: nonce too low".to_string()),
                "walk order {bodies:?}"
            );
            assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == 1));
            assert!(matches!(
                *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
                Some(HeldVerdict::Rejected { unjudged_seen: false, .. })
            ));
        }
        Ok(())
    }

    /// A full pool between two rejections does not undo the confirmation: two validators gave
    /// the same verdict, which a single byzantine validator cannot produce alone.
    #[tokio::test]
    async fn a_second_rejection_still_confirms_across_a_full_pool() -> eyre::Result<()> {
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(TRANSIENT_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;

        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().copied(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        assert_eq!(outcome, ForwardOutcome::Rejected("code -32000: nonce too low".to_string()));
        Ok(())
    }

    /// A held advisory rejection survives the per-transaction budget cutting the walk short:
    /// the caller reads the banked verdict back instead of tallying the transaction as
    /// unreached or abandoned, both of which claim no validator was ever handed it.
    #[tokio::test]
    async fn a_budget_cut_walk_still_reports_the_held_rejection() -> eyre::Result<()> {
        let rejection = |unjudged_seen| HeldVerdict::Rejected {
            validator: Box::new(test_key(1)),
            reason: "code -32000: nonce too low".to_string(),
            unjudged_seen,
        };
        let held = Mutex::new(Some(rejection(false)));
        let cut = timeout(Duration::from_millis(0), std::future::pending::<ForwardOutcome>()).await;
        eyre::ensure!(cut.is_err(), "a zero-budget timeout must elapse");

        let outcome = expired_walk_outcome(cut, &held);

        assert_eq!(outcome, ForwardOutcome::Rejected("code -32000: nonce too low".to_string()));
        // The verdict is consumed on read, and the polarity control holds: with nothing
        // banked, a cut walk reports that no endpoint was reached.
        let cut = timeout(Duration::from_millis(0), std::future::pending::<ForwardOutcome>()).await;
        eyre::ensure!(cut.is_err(), "a zero-budget timeout must elapse");
        assert_eq!(expired_walk_outcome(cut, &held), ForwardOutcome::NoEndpointReached);

        // A cut after a validator could not judge the transaction reads back no verdict either.
        let held = Mutex::new(Some(rejection(true)));
        let cut = timeout(Duration::from_millis(0), std::future::pending::<ForwardOutcome>()).await;
        eyre::ensure!(cut.is_err(), "a zero-budget timeout must elapse");
        assert_eq!(
            expired_walk_outcome(cut, &held),
            ForwardOutcome::Unconfirmed("code -32000: nonce too low".to_string())
        );
        Ok(())
    }

    /// A transient validator-local error between the rejection and the delivery is not a
    /// verdict: it must neither confirm the held rejection nor stop the walk from reaching
    /// the validator that accepts.
    #[tokio::test]
    async fn a_transient_error_does_not_confirm_a_rejection() -> eyre::Result<()> {
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(TRANSIENT_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(DELIVERY_BODY, Arc::new(AtomicUsize::new(0)))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;

        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().cloned(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        Ok(())
    }

    /// The answers a worker gateway gives while it is over one of its own limits or has no worker
    /// ready, and the plain-text refusal of a worker's own RPC server at its connection limit. The
    /// JSON-RPC codes are the gateway's own and overlap reth's: `-32000` is also reth's code for a
    /// verdict on the transaction.
    const BUSY_ANSWERS: [(&str, &str); 5] = [
        (
            "429 Too Many Requests",
            r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32006,"message":"rate limit exceeded; slow down and retry"}}"#,
        ),
        (
            "503 Service Unavailable",
            r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32009,"message":"gateway overloaded; retry later"}}"#,
        ),
        (
            "503 Service Unavailable",
            r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32010,"message":"gateway is holding too many request bytes; retry shortly"}}"#,
        ),
        (
            "503 Service Unavailable",
            r#"{"jsonrpc":"2.0","id":__ID__,"error":{"code":-32000,"message":"no upstream worker is ready"}}"#,
        ),
        ("429 Too Many Requests", "Too many connections. Please try again later."),
    ];

    /// An endpoint that answers but is over a limit is not unreachable: the walk goes on to the
    /// next validator and the endpoint is not demoted for [`UNREACHABLE_COOLDOWN`].
    #[tokio::test]
    async fn a_busy_endpoint_is_not_demoted_as_unreachable() -> eyre::Result<()> {
        for (status, body) in BUSY_ANSWERS {
            let endpoints = vec![
                scripted_status_endpoint(status, body, Arc::new(AtomicUsize::new(0)))?,
                scripted_endpoint(DELIVERY_BODY, Arc::new(AtomicUsize::new(0)))?,
            ];
            let (keys, providers) = scripted_chain(&endpoints)?;
            let skipped = Mutex::new(SkippedEndpoints::default());
            let cache = Mutex::new(EndpointCache::default());
            let outcome = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().cloned(),
                &providers,
                &Mutex::new(None),
                &skipped,
                &cache,
            )
            .await;

            assert!(
                matches!(outcome, ForwardOutcome::Delivered(_)),
                "{status} {body}: {outcome:?}"
            );
            let skipped = skipped.into_inner()?;
            assert!(skipped.unreachable.is_empty(), "{status} {body}: {skipped:?}");
            assert_eq!(skipped.busy.len(), 1, "{status} {body}: {skipped:?}");
            let demoted = cache.into_inner()?.unreachable;
            assert!(demoted.is_empty(), "{status} {body}: {demoted:?}");
        }
        Ok(())
    }

    /// A busy status counts even when its body cannot be read: one over the response cap, and one
    /// that never arrives.
    #[tokio::test]
    async fn a_busy_answer_with_an_unreadable_body_is_not_demoted() -> eyre::Result<()> {
        use std::io::Write as _;

        let oversized = "x".repeat(MAX_FORWARD_RESPONSE_BYTES + 1);
        let too_long =
            scripted_status_endpoint("503 Service Unavailable", oversized, Default::default())?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let stalled = format!("http://{}", listener.local_addr()?);
        std::thread::spawn(move || {
            // each connection is kept open, so the promised body neither arrives nor ends
            let _open: Vec<_> = listener
                .incoming()
                .map_while(Result::ok)
                .map(|mut stream| {
                    read_http_request(&mut stream);
                    let head = "HTTP/1.1 429 Too Many Requests\r\ncontent-length: 10\r\n\r\n";
                    let _ = stream.write_all(head.as_bytes());
                    stream
                })
                .collect();
        });

        for endpoint in [too_long, stalled] {
            let (keys, providers) = scripted_chain(std::slice::from_ref(&endpoint))?;
            let skipped = Mutex::new(SkippedEndpoints::default());
            let cache = Mutex::new(EndpointCache::default());
            let outcome = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().cloned(),
                &providers,
                &Mutex::new(None),
                &skipped,
                &cache,
            )
            .await;
            assert_eq!(outcome, ForwardOutcome::NoEndpointReached);
            assert_eq!(skipped.into_inner()?.busy.len(), 1, "{endpoint}");
            assert!(cache.into_inner()?.unreachable.is_empty(), "{endpoint}");
        }
        Ok(())
    }

    /// A validator behind a busy endpoint might have accepted the transaction, so one other
    /// validator's rejection is no verdict, whichever of the two is asked first.
    #[tokio::test]
    async fn a_rejection_beside_a_busy_endpoint_is_unconfirmed() -> eyre::Result<()> {
        for (status, body) in BUSY_ANSWERS {
            let endpoints = vec![
                scripted_status_endpoint(status, body, Arc::new(AtomicUsize::new(0)))?,
                scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            ];
            let (keys, providers) = scripted_chain(&endpoints)?;
            for order in [vec![keys[0], keys[1]], vec![keys[1], keys[0]]] {
                let outcome = walk_fallback_chain(
                    &[0_u8; 32],
                    order.into_iter(),
                    &providers,
                    &Mutex::new(None),
                    &Mutex::new(SkippedEndpoints::default()),
                    &Mutex::new(EndpointCache::default()),
                )
                .await;
                assert!(
                    matches!(outcome, ForwardOutcome::Unconfirmed(_)),
                    "{status} {body}: {outcome:?}"
                );
            }
        }
        Ok(())
    }

    /// While an endpoint is paused no walk sends it anything, and each one still counts it as a
    /// validator that could not judge the transaction. Once the pause has passed it is asked
    /// again, and its delivery is the verdict.
    #[tokio::test]
    async fn a_paused_endpoint_is_passed_over_until_its_pause_ends() -> eyre::Result<()> {
        let paused_hits = Arc::new(AtomicUsize::new(0));
        let endpoints = vec![
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&paused_hits))?,
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let (paused, _) = providers.get(&keys[0]).ok_or_else(|| eyre::eyre!("no provider"))?;
        let cache = Mutex::new(EndpointCache::default());
        lock(&cache).pause_endpoint(paused, Instant::now(), None);
        let walk = |order: Vec<BlsPublicKey>| {
            let (cache, providers) = (&cache, &providers);
            async move {
                walk_fallback_chain(
                    &[0_u8; 32],
                    order.into_iter(),
                    providers,
                    &Mutex::new(None),
                    &Mutex::new(SkippedEndpoints::default()),
                    cache,
                )
                .await
            }
        };

        for order in [vec![keys[0], keys[1]], vec![keys[1], keys[0]]] {
            let outcome = walk(order).await;
            assert!(matches!(outcome, ForwardOutcome::Unconfirmed(_)), "{outcome:?}");
        }
        assert_eq!(walk(vec![keys[0]]).await, ForwardOutcome::NoEndpointReached);
        assert_eq!(paused_hits.load(Ordering::SeqCst), 0, "a paused endpoint must not be sent to");

        cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .busy
            .values_mut()
            .for_each(|pause| pause.until = Instant::now());
        let outcome = walk(vec![keys[1], keys[0]]).await;
        assert!(matches!(outcome, ForwardOutcome::Delivered(_)), "{outcome:?}");
        assert_eq!(paused_hits.load(Ordering::SeqCst), 1);
        assert!(
            cache.into_inner()?.busy.is_empty(),
            "an answer that is not busy must end the series of pauses"
        );
        Ok(())
    }

    /// Each busy answer after a pause doubles the next pause up to the cap; the answer to a send
    /// from before a pause belongs to it and changes nothing, whether it lands in the pause or
    /// after its end; any other answer starts over.
    #[tokio::test(start_paused = true)]
    async fn repeated_busy_answers_lengthen_the_pause_up_to_the_cap() {
        const URL: &str = "https://validator.example.com/";
        let mut cache = EndpointCache::default();
        for seconds in [1, 2, 4, 4, 4] {
            let length = Duration::from_secs(seconds);
            let sent = Instant::now();
            // the refusal comes at once, as a gateway at its capacity gives it
            tokio::time::advance(Duration::from_millis(1)).await;
            cache.pause_endpoint(URL, sent, None);
            let started = BusyPause { until: Instant::now() + length, length };
            assert_eq!(cache.busy.get(URL), Some(&started));

            for (left, paused) in [(1, true), (0, false)] {
                let now = started.until - Duration::from_millis(left);
                tokio::time::advance(now - Instant::now()).await;
                assert_eq!(cache.is_paused(URL), paused);
                cache.pause_endpoint(URL, sent, Some(RETRY_AFTER_CAP));
                cache.resume_endpoint(URL, sent);
                assert_eq!(cache.busy.get(URL), Some(&started), "a late answer changes nothing");
            }
        }
        cache.resume_endpoint(URL, Instant::now());
        cache.pause_endpoint(URL, Instant::now(), None);
        assert_eq!(cache.busy.get(URL).map(|pause| pause.length), Some(BUSY_PAUSE));
        assert!(cache.unreachable.is_empty(), "a pause is not a demotion");
    }

    /// An endpoint gets the pause it asks for when that is longer than its own would be, up to the
    /// cap. The pause after that one is its own again.
    #[tokio::test(start_paused = true)]
    async fn a_retry_after_lengthens_the_pause_and_never_shortens_it() {
        const URL: &str = "https://validator.example.com/";
        let mut cache = EndpointCache::default();
        for (asked, seconds) in
            [(Some(1), 1), (Some(1), 2), (Some(0), 4), (Some(10), 10), (Some(3600), 30), (None, 4)]
        {
            let length = Duration::from_secs(seconds);
            cache.pause_endpoint(URL, Instant::now(), asked.map(Duration::from_secs));
            assert_eq!(cache.busy.get(URL).map(|pause| pause.length), Some(length), "{asked:?}");
            tokio::time::advance(length).await;
            assert!(!cache.is_paused(URL));
        }
    }

    /// The walk pauses an endpoint for as long as its `Retry-After` asks.
    #[tokio::test]
    async fn a_walk_grants_the_retry_after_of_a_busy_answer() -> eyre::Result<()> {
        let busy = scripted_status_endpoint(
            "429 Too Many Requests\r\nretry-after: 12",
            "",
            Arc::new(AtomicUsize::new(0)),
        )?;
        let (keys, providers) = scripted_chain(&[busy])?;
        let cache = Mutex::new(EndpointCache::default());
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.into_iter(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &cache,
        )
        .await;
        assert_eq!(outcome, ForwardOutcome::NoEndpointReached);
        let pauses: Vec<_> = lock(&cache).busy.values().map(|pause| pause.length).collect();
        assert_eq!(pauses, [Duration::from_secs(12)]);
        Ok(())
    }

    /// A gateway that refuses some sends at once and serves the ones it admitted slowly: the
    /// delivery of a send from before the pause lands after the pause is over and does not end the
    /// series, so the next busy answer still lengthens the pause.
    #[tokio::test]
    async fn a_late_delivery_does_not_end_a_series_of_pauses() -> eyre::Result<()> {
        let (admitted, wait_admitted) = tokio::sync::oneshot::channel();
        let (serve, wait_serve) = std::sync::mpsc::channel::<()>();
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        std::thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                let _ = admitted.send(());
                let _ = wait_serve.recv();
                let _ = serve_one(stream, "200 OK", DELIVERY_BODY);
            }
        });
        let (keys, providers) = scripted_chain(&[endpoint])?;
        let (url, _) = providers.get(&keys[0]).ok_or_else(|| eyre::eyre!("no provider"))?;
        let cache = Mutex::new(EndpointCache::default());
        let (held, skipped) = (Mutex::new(None), Mutex::new(SkippedEndpoints::default()));
        let walk = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().copied(),
            &providers,
            &held,
            &skipped,
            &cache,
        );
        let busy_meanwhile = async {
            wait_admitted.await?;
            lock(&cache).pause_endpoint(url, Instant::now(), None);
            // the pause is over before the delivery lands
            lock(&cache).busy.values_mut().for_each(|pause| pause.until = Instant::now());
            serve.send(())?;
            eyre::Ok(())
        };
        let (outcome, busy_meanwhile) = tokio::join!(walk, busy_meanwhile);
        busy_meanwhile?;

        assert!(matches!(outcome, ForwardOutcome::Delivered(_)), "{outcome:?}");
        assert!(!lock(&cache).is_paused(url));
        lock(&cache).pause_endpoint(url, Instant::now(), None);
        let pauses: Vec<_> = lock(&cache).busy.values().map(|pause| pause.length).collect();
        assert_eq!(pauses, [BUSY_PAUSE * 2]);
        Ok(())
    }

    /// A send that times out does not demote an endpoint that has answered another send, since this
    /// one began, that it is over a limit. Its validator counts as one that could not judge the
    /// transaction. Without such an answer, or with one from before the send, the endpoint is
    /// demoted.
    #[tokio::test]
    async fn a_timeout_behind_a_busy_answer_is_busy() -> eyre::Result<()> {
        for (busy, demoted) in [("never", true), ("before", true), ("meanwhile", false)] {
            let endpoints = vec![
                scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
                blackhole_endpoint()?,
            ];
            let (keys, providers) = scripted_chain(&endpoints)?;
            let (url, _) = providers.get(&keys[1]).ok_or_else(|| eyre::eyre!("no provider"))?;
            let cache = Mutex::new(EndpointCache::default());
            if busy == "before" {
                lock(&cache).pause_endpoint(url, Instant::now(), None);
                lock(&cache).busy.values_mut().for_each(|pause| pause.until = Instant::now());
            }
            let (held, skipped) = (Mutex::new(None), Mutex::new(SkippedEndpoints::default()));
            let walk = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().copied(),
                &providers,
                &held,
                &skipped,
                &cache,
            );
            let busy_meanwhile = async {
                // the hanging send begins in the same step that holds the rejection
                while lock(&held).is_none() {
                    tokio::task::yield_now().await;
                }
                // nothing else answers, so from here on the clock skips to the next timer
                tokio::time::pause();
                tokio::time::sleep(Duration::from_secs(2)).await;
                if busy == "meanwhile" {
                    lock(&cache).pause_endpoint(url, Instant::now(), None);
                }
            };
            let (outcome, ()) = tokio::join!(walk, busy_meanwhile);
            tokio::time::resume();

            let cache = cache.into_inner()?;
            assert_eq!(cache.unreachable.contains_key(url), demoted, "{busy}");
            assert_eq!(cache.busy.contains_key(url), !demoted, "{busy}");
            assert_eq!(skipped.into_inner()?.busy.contains(url), !demoted, "{busy}");
            assert_eq!(
                matches!(outcome, ForwardOutcome::Unconfirmed(_)),
                !demoted,
                "{busy}: {outcome:?}"
            );
        }
        Ok(())
    }

    /// A lone rejection is requeued often enough to outlast the longest pause that no `Retry-After`
    /// asked for, so an endpoint that recovers is asked again before that one rejection becomes
    /// final.
    #[test]
    fn a_lone_rejection_outlasts_the_longest_pause() {
        assert!(BUSY_PAUSE_CAP < REQUEUE_GRACE * u32::from(MAX_UNCONFIRMED_REQUEUES));
        assert!(BUSY_PAUSE_CAP < UNREACHABLE_COOLDOWN);
    }

    /// An endpoint that was busy once in a batch is asked nothing more in that batch, even when its
    /// pause has passed, so one account's later transactions do not return to a validator that is
    /// missing the ones before them. The next batch asks it again.
    #[tokio::test]
    async fn a_batch_does_not_return_to_an_endpoint_that_was_busy() -> eyre::Result<()> {
        let (owner_hits, other_hits) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
        let (status, body) = BUSY_ANSWERS[0];
        let endpoints = vec![
            scripted_answers(
                vec![(status, body.to_owned()), ("200 OK", DELIVERY_BODY.to_owned())],
                Arc::clone(&owner_hits),
            )?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&other_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let cache = Mutex::new(EndpointCache::default());
        let batches = [Mutex::new(SkippedEndpoints::default()), Mutex::default()];
        for (batch, owner, other) in [(0, 1, 1), (0, 1, 2), (1, 2, 2)] {
            let outcome = walk_fallback_chain(
                &[0_u8; 32],
                keys.iter().cloned(),
                &providers,
                &Mutex::new(None),
                &batches[batch],
                &cache,
            )
            .await;
            assert!(matches!(outcome, ForwardOutcome::Delivered(_)), "{outcome:?}");
            assert_eq!(owner_hits.load(Ordering::SeqCst), owner);
            assert_eq!(other_hits.load(Ordering::SeqCst), other);
            // the pause ends before the next walk
            lock(&cache).busy.values_mut().for_each(|pause| pause.until = Instant::now());
        }
        Ok(())
    }

    /// Two validators behind one busy endpoint cost one request, and one other validator's
    /// rejection stays unconfirmed.
    #[tokio::test]
    async fn two_validators_on_one_busy_endpoint_are_asked_once() -> eyre::Result<()> {
        let hits = Arc::new(AtomicUsize::new(0));
        let (status, body) = BUSY_ANSWERS[0];
        let shared = scripted_status_endpoint(status, body, Arc::clone(&hits))?;
        let rejecting = scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?;
        let (keys, providers) = scripted_chain(&[shared.clone(), shared, rejecting])?;
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().cloned(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        assert!(matches!(outcome, ForwardOutcome::Unconfirmed(_)), "{outcome:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// Multiple inactive refusals are endpoint-local, so an active fallback still receives the tx.
    #[tokio::test]
    async fn inactive_validators_do_not_stop_the_fallback_chain() -> eyre::Result<()> {
        let error = crate::rpc_fee_cap::ensure_can_submit(tn_types::NodeMode::CvvInactive)
            .err()
            .ok_or_else(|| eyre::eyre!("inactive admission must refuse the transaction"))?;
        // Serialize the production refusal rather than duplicating its code or message.
        let payload = format!(
            r#"{{"jsonrpc":"2.0","id":__ID__,"error":{}}}"#,
            serde_json::to_string(&error)?,
        );
        let first_hits = Arc::new(AtomicUsize::new(0));
        let second_hits = Arc::new(AtomicUsize::new(0));
        let active_hits = Arc::new(AtomicUsize::new(0));
        let endpoints = vec![
            scripted_endpoint(payload.clone(), Arc::clone(&first_hits))?,
            scripted_endpoint(payload, Arc::clone(&second_hits))?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&active_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let held = Mutex::new(None);
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().cloned(),
            &providers,
            &held,
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        assert!(matches!(outcome, ForwardOutcome::Delivered(_)), "unexpected outcome: {outcome:?}");
        assert_eq!(first_hits.load(Ordering::SeqCst), 1);
        assert_eq!(second_hits.load(Ordering::SeqCst), 1);
        assert_eq!(active_hits.load(Ordering::SeqCst), 1);
        assert!(matches!(
            *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
            Some(HeldVerdict::Delivered(_))
        ));
        Ok(())
    }

    /// Exercise two false acknowledgements through real RPCs, advancing only after three outputs.
    async fn assert_inclusion_aware_delivery(first_reply: &'static str) -> eyre::Result<()> {
        use crate::forward_pending::{PendingForwards, RetentionLimits, SubmissionHead};

        let now = std::time::Instant::now();
        let tx = vec![0_u8; 32];
        let hash = keccak256(&tx);
        let mut pending = PendingForwards::new(RetentionLimits::new(1, 4096));
        assert!(pending
            .admit(
                vec![(hash, tx.clone())],
                SubmissionHead::new(0, Some(0)),
                now,
                FORWARD_BATCH_BUDGET,
                FORWARD_PENDING_LIFETIME,
                REQUEUE_GRACE,
            )
            .is_some());
        let owner_hits = Arc::new(AtomicUsize::new(0));
        let fallback_hits = Arc::new(AtomicUsize::new(0));
        let untouched_hits = Arc::new(AtomicUsize::new(0));
        let endpoints = vec![
            scripted_endpoint(first_reply, Arc::clone(&owner_hits))?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&fallback_hits))?,
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&untouched_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let ordered = keys
            .iter()
            .take(1)
            .copied()
            .chain(std::iter::once(test_key(99)))
            .chain(keys.iter().copied());
        let held = Mutex::new(None);
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            ordered,
            &providers,
            &held,
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;

        let validator = delivery_validator(outcome)?;
        pending.accepted(&hash, validator);
        assert_eq!(owner_hits.load(Ordering::SeqCst), 1, "a validator is tried only once");
        assert_eq!(
            fallback_hits.load(Ordering::SeqCst),
            0,
            "an acknowledgement starts an inclusion window"
        );
        assert_eq!(untouched_hits.load(Ordering::SeqCst), 0);
        assert_eq!(
            *held.lock().unwrap_or_else(|poisoned| poisoned.into_inner()),
            Some(HeldVerdict::Delivered(Box::new(validator)))
        );

        pending.committed(1, 1_u64, []);
        pending.committed(2, 2_u64, []);
        assert!(pending.ready(now + REQUEUE_GRACE, 1).0.is_empty());
        pending.committed(3, 3_u64, []);
        let (ready, _) = pending.ready(now + REQUEUE_GRACE, 1);
        assert_eq!(ready, vec![(hash, tx.clone())]);
        assert!(pending
            .admit(
                ready,
                SubmissionHead::new(3, Some(3)),
                now + REQUEUE_GRACE,
                FORWARD_BATCH_BUDGET,
                FORWARD_PENDING_LIFETIME,
                REQUEUE_GRACE,
            )
            .is_some());
        let accepted_by = pending.accepted_by(&hash);
        let outcome = walk_fallback_chain(
            &tx,
            remaining_targets(keys.first().copied(), &keys, &accepted_by),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        pending.accepted(&hash, delivery_validator(outcome)?);
        assert_eq!(owner_hits.load(Ordering::SeqCst), 1);
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 1);
        assert_eq!(untouched_hits.load(Ordering::SeqCst), 0);

        (4..=6).for_each(|output| pending.committed(output, output, []));
        let (ready, _) = pending.ready(now + REQUEUE_GRACE * 2, 1);
        assert_eq!(ready, vec![(hash, tx.clone())]);
        assert!(pending
            .admit(
                ready,
                SubmissionHead::new(6, Some(6)),
                now + REQUEUE_GRACE * 2,
                FORWARD_BATCH_BUDGET,
                FORWARD_PENDING_LIFETIME,
                REQUEUE_GRACE,
            )
            .is_some());
        let accepted_by = pending.accepted_by(&hash);
        let outcome = walk_fallback_chain(
            &tx,
            remaining_targets(keys.first().copied(), &keys, &accepted_by),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        pending.accepted(&hash, delivery_validator(outcome)?);
        assert_eq!(owner_hits.load(Ordering::SeqCst), 1);
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 1);
        assert_eq!(untouched_hits.load(Ordering::SeqCst), 1);
        pending.committed(7, 7, [hash]);
        (8..=10).for_each(|output| pending.committed(output, output, []));
        assert!(pending.ready(now + REQUEUE_GRACE * 3, 1).0.is_empty());
        Ok(())
    }

    /// Production admission retains an RPC acceptance and suppresses a duplicate client submission.
    #[tokio::test]
    async fn accepted_forward_is_retained_and_duplicate_admission_is_suppressed() -> eyre::Result<()>
    {
        use crate::{test_utils::TransactionFactory, RethChainSpec, RethEnv};
        use tn_types::{
            gas_accumulator::BaseFeeContainer, test_genesis, Address, Bytes, Encodable2718 as _,
            GenesisAccount, U256,
        };

        let directory = tempfile::TempDir::new()?;
        let manager = TaskManager::default();
        let mut factory = TransactionFactory::new();
        let genesis = test_genesis().extend_accounts([(
            factory.address(),
            GenesisAccount::default().with_balance(U256::MAX),
        )]);
        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let environment =
            RethEnv::new_for_temp_chain(chain.clone(), directory.path(), &manager, None)?;
        let pool = environment.init_txn_pool_without_maintenance(BaseFeeContainer::default())?;
        let tx = factory.create_eip1559(
            chain,
            Some(21_000),
            7,
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let hash = *tx.hash();
        let bytes = tx.encoded_2718();
        let (url, hits) = counting_ok_endpoint()?;
        let key = test_key(1);
        let rpcs = vec![(key, test_rpc(&url)?)];
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );
        assert!(forwarder.forward_txns(vec![bytes.clone()], vec![key], rpcs.clone()));
        let drained = timeout(
            Duration::from_secs(5),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await??;
        drop(drained);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(pool.pending_forwards().accepted_by(&hash), BTreeSet::from([key]));
        assert!(forwarder.forward_txns(vec![bytes], vec![key], rpcs));
        let drained = timeout(
            Duration::from_secs(5),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await??;
        drop(drained);
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "an outstanding acknowledgement must suppress duplicates"
        );
        Ok(())
    }

    /// A worker pool without maintenance on a temp chain that funds `factory`'s sender, with the
    /// directory and env that keep it alive and the chain to sign for.
    fn funded_pool(
        factory: &crate::test_utils::TransactionFactory,
        manager: &TaskManager,
    ) -> eyre::Result<(tempfile::TempDir, crate::RethEnv, Arc<crate::RethChainSpec>, WorkerTxPool)>
    {
        use tn_types::{gas_accumulator::BaseFeeContainer, test_genesis, GenesisAccount, U256};

        let directory = tempfile::TempDir::new()?;
        let genesis = test_genesis().extend_accounts([(
            factory.address(),
            GenesisAccount::default().with_balance(U256::MAX),
        )]);
        let chain: Arc<crate::RethChainSpec> = Arc::new(genesis.into());
        let environment =
            crate::RethEnv::new_for_temp_chain(chain.clone(), directory.path(), manager, None)?;
        let pool = environment.init_txn_pool_without_maintenance(BaseFeeContainer::default())?;
        Ok((directory, environment, chain, pool))
    }

    /// A signed transfer from `factory` with fee cap `max_fee_per_gas`, as raw bytes and hash.
    fn signed_transfer(
        factory: &mut crate::test_utils::TransactionFactory,
        chain: Arc<crate::RethChainSpec>,
        max_fee_per_gas: u128,
    ) -> (Vec<u8>, alloy::primitives::B256) {
        use tn_types::{Address, Bytes, Encodable2718 as _, U256};

        let tx = factory.create_eip1559(
            chain,
            Some(21_000),
            max_fee_per_gas,
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        (tx.encoded_2718(), *tx.hash())
    }

    /// Wait until every forward task `forwarder` spawned has finished.
    async fn forwards_finished(forwarder: &WorkerRpcForwarder) -> eyre::Result<()> {
        let drained = timeout(
            Duration::from_secs(20),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await??;
        drop(drained);
        Ok(())
    }

    /// Every honest validator's pool is full and one validator answers `-32000`: the observer
    /// returns the transaction to its pool instead of dropping a transaction it acknowledged.
    ///
    /// The fallback order is shuffled per forward, so the rejecting validator may be dialed
    /// first, last or in between; the outcome must not depend on it.
    #[tokio::test]
    async fn a_lone_rejection_among_full_pools_is_requeued_not_dropped() -> eyre::Result<()> {
        use tn_types::MIN_PROTOCOL_BASE_FEE;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // the forward task runs on this current-thread runtime, so it records here too
        let _local = metrics::set_default_local_recorder(&recorder);
        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, pool) = funded_pool(&factory, &manager)?;
        let (bytes, hash) = signed_transfer(&mut factory, chain, MIN_PROTOCOL_BASE_FEE.into());
        let hits: [Arc<AtomicUsize>; 3] = Default::default();
        let keys: Vec<BlsPublicKey> = (1..=3).map(test_key).collect();
        let rpcs = [REJECTION_BODY, TRANSIENT_BODY, TRANSIENT_BODY]
            .into_iter()
            .zip(&hits)
            .zip(&keys)
            .map(|((body, hits), key)| {
                scripted_endpoint(body, Arc::clone(hits))
                    .and_then(|url| test_rpc(&url))
                    .map(|rpc| (*key, rpc))
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );

        assert!(forwarder.forward_txns(vec![bytes], keys, rpcs));
        forwards_finished(&forwarder).await?;

        assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == 1));
        assert!(pool.get(&hash).is_some(), "the transaction must be back in the worker's pool");
        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(dropped_counter(&snapshot, "rejected"), Some(0));
        assert_eq!(dropped_counter(&snapshot, "unconfirmed"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_requeued_total"), Some(1));
        Ok(())
    }

    /// The same with the other validators' gateways busy instead of their pools full: the observer
    /// returns the transaction to its pool, and once the gateways take requests again the next
    /// walk delivers it. Neither gateway is held to be unreachable in between. Between the walks
    /// the test removes the requeued transaction from the pool, as the batch builder's prune does.
    #[tokio::test]
    async fn a_lone_rejection_among_busy_gateways_is_requeued_not_dropped() -> eyre::Result<()> {
        use crate::TxPool as _;
        use tn_types::MIN_PROTOCOL_BASE_FEE;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // the forward task runs on this current-thread runtime, so it records here too
        let _local = metrics::set_default_local_recorder(&recorder);
        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, mut pool) = funded_pool(&factory, &manager)?;
        let (bytes, hash) = signed_transfer(&mut factory, chain, MIN_PROTOCOL_BASE_FEE.into());
        let keys: Vec<BlsPublicKey> = (1..=3).map(test_key).collect();
        let hits: [Arc<AtomicUsize>; 3] = Default::default();
        let recovering = |(status, body): (&'static str, &str), hits: &Arc<AtomicUsize>| {
            let answers = vec![(status, body.to_owned()), ("200 OK", DELIVERY_BODY.to_owned())];
            scripted_answers(answers, Arc::clone(hits))
        };
        let rpcs = [
            scripted_endpoint(REJECTION_BODY, Arc::clone(&hits[0]))?,
            recovering(BUSY_ANSWERS[0], &hits[1])?,
            recovering(BUSY_ANSWERS[1], &hits[2])?,
        ]
        .iter()
        .zip(&keys)
        .map(|(url, key)| test_rpc(url).map(|rpc| (*key, rpc)))
        .collect::<eyre::Result<Vec<_>>>()?;
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );

        assert!(forwarder.forward_txns(vec![bytes.clone()], keys.clone(), rpcs.clone()));
        forwards_finished(&forwarder).await?;

        assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == 1));
        assert!(pool.get(&hash).is_some(), "the transaction must be back in the worker's pool");
        assert!(pool.pending_forwards().accepted_by(&hash).is_empty());

        pool.remove_unsupported_txs(vec![hash]);
        lock(&forwarder.cache).busy.values_mut().for_each(|pause| pause.until = Instant::now());
        assert!(forwarder.forward_txns(vec![bytes], keys, rpcs));
        forwards_finished(&forwarder).await?;

        assert_eq!(pool.pending_forwards().accepted_by(&hash).len(), 1, "the next walk delivers");
        assert!(demoted_urls(&forwarder).is_empty());
        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(dropped_counter(&snapshot, "rejected"), Some(0));
        assert_eq!(dropped_counter(&snapshot, "unconfirmed"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_requeued_total"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forward_endpoints_demoted_total"), Some(0));
        assert_eq!(counter(&snapshot, "tn_reth.forward_endpoint_pauses_total"), Some(2));
        Ok(())
    }

    /// A batch keeps skipping an endpoint that was busy when the batch met it, over all of its
    /// transactions: the account's later transactions follow the first to the other validator even
    /// though every pause here ends at once.
    #[tokio::test]
    async fn a_batch_skips_a_busy_endpoint_to_its_end() -> eyre::Result<()> {
        use tn_types::MIN_PROTOCOL_BASE_FEE;

        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, _pool) = funded_pool(&factory, &manager)?;
        let batch: Vec<Vec<u8>> = (0..3)
            .map(|_| signed_transfer(&mut factory, chain.clone(), MIN_PROTOCOL_BASE_FEE.into()).0)
            .collect();
        let (owner_hits, other_hits) = <(Arc<AtomicUsize>, Arc<AtomicUsize>)>::default();
        let (status, body) = BUSY_ANSWERS[0];
        let owner = scripted_answers(
            vec![(status, body.to_owned()), ("200 OK", DELIVERY_BODY.to_owned())],
            Arc::clone(&owner_hits),
        )?;
        let other = scripted_endpoint(DELIVERY_BODY, Arc::clone(&other_hits))?;
        let rpcs = vec![(test_key(1), test_rpc(&owner)?), (test_key(2), test_rpc(&other)?)];
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::AllowPrivate, None);

        // the one committee slot makes the busy endpoint's validator the owner of every sender
        assert!(forwarder.forward_txns(batch, vec![test_key(1)], rpcs));
        let end_every_pause = async {
            loop {
                lock(&forwarder.cache).busy.values_mut().for_each(|p| p.until = Instant::now());
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            finished = forwards_finished(&forwarder) => finished?,
            () = end_every_pause => {}
        }

        assert_eq!(owner_hits.load(Ordering::SeqCst), 1);
        assert_eq!(other_hits.load(Ordering::SeqCst), 3);
        Ok(())
    }

    /// Three scripted validators answering `bodies`, keyed `test_key(1)` to `test_key(3)` in
    /// order, as the committee slots and advertised endpoints `forward_txns` takes, with each
    /// endpoint's hit counter.
    #[allow(clippy::type_complexity)]
    fn scripted_committee(
        bodies: [&'static str; 3],
    ) -> eyre::Result<(Vec<BlsPublicKey>, Vec<(BlsPublicKey, RpcInfo)>, [Arc<AtomicUsize>; 3])>
    {
        let hits: [Arc<AtomicUsize>; 3] = Default::default();
        let keys: Vec<BlsPublicKey> = (1..=3).map(test_key).collect();
        let rpcs = bodies
            .into_iter()
            .zip(&hits)
            .zip(&keys)
            .map(|((body, hits), key)| {
                scripted_endpoint(body, Arc::clone(hits))
                    .and_then(|url| test_rpc(&url))
                    .map(|rpc| (*key, rpc))
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        Ok((keys, rpcs, hits))
    }

    /// One validator answers `-32000` and every other one refuses the transaction as underpriced
    /// for its operator. Those validators judged the transaction and would refuse it on every
    /// pass, so the lone rejection is final: the transaction is dropped as rejected, not
    /// returned to the pool to loop.
    #[tokio::test]
    async fn a_lone_rejection_among_node_local_refusals_is_dropped() -> eyre::Result<()> {
        use tn_types::MIN_PROTOCOL_BASE_FEE;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // the forward task runs on this current-thread runtime, so it records here too
        let _local = metrics::set_default_local_recorder(&recorder);
        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, pool) = funded_pool(&factory, &manager)?;
        let (bytes, hash) = signed_transfer(&mut factory, chain, MIN_PROTOCOL_BASE_FEE.into());
        let (keys, rpcs, hits) =
            scripted_committee([REJECTION_BODY, UNDERPRICED_BODY, UNDERPRICED_BODY])?;
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );

        assert!(forwarder.forward_txns(vec![bytes], keys, rpcs));
        forwards_finished(&forwarder).await?;

        assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == 1));
        assert!(pool.get(&hash).is_none(), "the rejected transaction must not be requeued");
        assert!(pool.pending_forwards().accepted_by(&hash).is_empty());
        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(dropped_counter(&snapshot, "rejected"), Some(1));
        assert_eq!(dropped_counter(&snapshot, "unconfirmed"), Some(0));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_requeued_total"), Some(0));
        Ok(())
    }

    /// A lone rejection among full pools returns the transaction to the pool on each of
    /// [`MAX_UNCONFIRMED_REQUEUES`] walks, and the next walk drops it as rejected, so a lasting
    /// split cannot hold it in the pool forever. Between passes the test removes the requeued
    /// transaction from the pool, as the batch builder's prune does when a batch is admitted.
    #[tokio::test]
    async fn a_lone_rejection_among_full_pools_is_dropped_after_the_requeue_cap() -> eyre::Result<()>
    {
        use crate::TxPool as _;
        use tn_types::MIN_PROTOCOL_BASE_FEE;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = metrics::set_default_local_recorder(&recorder);
        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, mut pool) = funded_pool(&factory, &manager)?;
        let (bytes, hash) = signed_transfer(&mut factory, chain, MIN_PROTOCOL_BASE_FEE.into());
        let (keys, rpcs, hits) =
            scripted_committee([REJECTION_BODY, TRANSIENT_BODY, TRANSIENT_BODY])?;
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );
        let walks = usize::from(MAX_UNCONFIRMED_REQUEUES) + 1;

        for walk in 1..=walks {
            assert!(forwarder.forward_txns(vec![bytes.clone()], keys.clone(), rpcs.clone()));
            forwards_finished(&forwarder).await?;
            let requeued = pool.get(&hash).is_some();
            assert_eq!(requeued, walk < walks, "walk {walk} of {walks}");
            pool.remove_unsupported_txs(vec![hash]);
        }

        assert!(hits.iter().all(|hits| hits.load(Ordering::SeqCst) == walks));
        assert!(pool.pending_forwards().accepted_by(&hash).is_empty());
        let snapshot = snapshotter.snapshot().into_vec();
        let cap = u64::from(MAX_UNCONFIRMED_REQUEUES);
        assert_eq!(dropped_counter(&snapshot, "unconfirmed"), Some(cap));
        assert_eq!(dropped_counter(&snapshot, "rejected"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_requeued_total"), Some(cap));
        Ok(())
    }

    /// A transaction that got no verdict and that the worker's pool then refuses to take back is
    /// counted by the refusal's reason instead of vanishing uncounted.
    #[tokio::test]
    async fn a_requeue_the_pool_refuses_is_counted() -> eyre::Result<()> {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = metrics::set_default_local_recorder(&recorder);
        let manager = TaskManager::default();
        let mut factory = crate::test_utils::TransactionFactory::new();
        let (_directory, _environment, chain, pool) = funded_pool(&factory, &manager)?;
        // a fee cap of one wei is below every pool's protocol minimum, so the pool refuses it
        let (bytes, hash) = signed_transfer(&mut factory, chain, 1);
        // a port with nothing behind it: the walk reaches no validator
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = closed.local_addr()?;
        drop(closed);
        let forwarder = WorkerRpcForwarder::new(
            manager.get_spawner(),
            ForwardTargetPolicy::AllowPrivate,
            Some(pool.clone()),
        );

        assert!(forwarder.forward_txns(
            vec![bytes],
            vec![test_key(1)],
            vec![(test_key(1), test_rpc(&format!("http://{addr}"))?)],
        ));
        forwards_finished(&forwarder).await?;

        assert!(pool.get(&hash).is_none());
        assert!(pool.pending_forwards().accepted_by(&hash).is_empty());
        let snapshot = snapshotter.snapshot().into_vec();
        assert_eq!(dropped_counter(&snapshot, "unreached"), Some(1));
        assert_eq!(counter(&snapshot, "tn_reth.forwarded_txns_requeued_total"), Some(0));
        let refused = |reason: &str| {
            snapshot.iter().find_map(|(key, _, _, value)| {
                (key.key().name() == "tn_reth.forwarded_txns_requeue_refused_total"
                    && key.key().labels().any(|l| l.key() == "reason" && l.value() == reason))
                .then_some(value)
                .and_then(|value| match value {
                    DebugValue::Counter(count) => Some(*count),
                    DebugValue::Gauge(_) | DebugValue::Histogram(_) => None,
                })
            })
        };
        assert_eq!(refused("fee_cap_below_minimum"), Some(1));
        assert_eq!(refused("unrecoverable"), Some(0));
        Ok(())
    }

    /// A validator whose worker lane is inactive answers `-32000`, the code of a considered
    /// rejection. Its message says the lane could not judge the transaction, so the walk tries
    /// the next validator instead of holding it as a verdict, and a lone rejection elsewhere is
    /// no verdict either. Both production refusals are serialized here rather than copied, so a
    /// rewording breaks this test instead of the classification.
    #[test]
    fn inactive_worker_refusals_try_the_next_validator() -> eyre::Result<()> {
        let admission = crate::worker::WorkerRpcAdmission::default();
        admission.set_state(crate::worker::WorkerRpcState::Inactive);
        let lane_closed = admission
            .ensure_active()
            .err()
            .ok_or_else(|| eyre::eyre!("an inactive lane must refuse submissions"))?;
        for refusal in [lane_closed, crate::rpc_fee_cap::inactive_worker_error()] {
            let code = i64::from(refusal.code());
            assert_eq!(code, INVALID_INPUT_RPC_CODE);
            assert_eq!(
                classify_server_error(code, refusal.message().to_string()),
                Disposition::Unjudged(refusal.message().to_string())
            );
        }
        Ok(())
    }

    /// Extract the successful validator while reporting unexpected RPC outcomes as test failures.
    fn delivery_validator(outcome: ForwardOutcome) -> eyre::Result<BlsPublicKey> {
        match outcome {
            ForwardOutcome::Delivered(validator) => Ok(*validator),
            ForwardOutcome::Rejected(reason) => Err(eyre::eyre!("unexpected rejection: {reason}")),
            ForwardOutcome::Unconfirmed(reason) => {
                Err(eyre::eyre!("unexpected unconfirmed rejection: {reason}"))
            }
            ForwardOutcome::NoEndpointReached => Err(eyre::eyre!("no validator accepted")),
        }
    }

    /// False success cannot suppress later submissions when canonical outputs omit the transaction.
    #[tokio::test]
    async fn a_claimed_delivery_retries_after_missing_inclusion() -> eyre::Result<()> {
        assert_inclusion_aware_delivery(DELIVERY_BODY).await
    }

    /// An "already known" acknowledgement starts the same inclusion window as ordinary success.
    #[tokio::test]
    async fn an_already_known_reply_retries_after_missing_inclusion() -> eyre::Result<()> {
        assert_inclusion_aware_delivery(ALREADY_KNOWN_BODY).await
    }

    /// The healthy path finishes without waiting for failing or rejecting fallback endpoints.
    #[tokio::test]
    async fn a_delivery_survives_failing_fallbacks() -> eyre::Result<()> {
        let fallback_hits = Arc::new(AtomicUsize::new(0));
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = closed.local_addr()?;
        drop(closed);
        let endpoints = vec![
            scripted_endpoint(DELIVERY_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(TRANSIENT_BODY, Arc::new(AtomicUsize::new(0)))?,
            format!("http://{addr}"),
            scripted_endpoint(DELIVERY_BODY, Arc::clone(&fallback_hits))?,
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let held = Mutex::new(None);
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().copied(),
            &providers,
            &held,
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        assert_eq!(fallback_hits.load(Ordering::SeqCst), 0);

        // Removing the last fallback also leaves the first acceptance sufficient for this send.
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().take(keys.len().saturating_sub(1)).copied(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        Ok(())
    }

    /// A single advertised validator reports its acceptance to the inclusion tracker.
    #[tokio::test]
    async fn a_single_validator_delivery_still_stands() -> eyre::Result<()> {
        let (endpoint, hits) = counting_ok_endpoint()?;
        let (keys, providers) = scripted_chain(&[endpoint])?;
        let outcome = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().copied(),
            &providers,
            &Mutex::new(None),
            &Mutex::new(SkippedEndpoints::default()),
            &Mutex::new(EndpointCache::default()),
        )
        .await;
        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// An acceptance after a rejection completes before a hanging fallback is contacted.
    #[tokio::test]
    async fn an_acceptance_finishes_before_a_hanging_fallback() -> eyre::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (connected, received) = tokio::sync::oneshot::channel();
        let hanging = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let _ = connected.send(());
            std::future::pending::<()>().await;
            drop(stream);
            Ok::<(), std::io::Error>(())
        });
        let endpoints = vec![
            scripted_endpoint(REJECTION_BODY, Arc::new(AtomicUsize::new(0)))?,
            scripted_endpoint(DELIVERY_BODY, Arc::new(AtomicUsize::new(0)))?,
            format!("http://{addr}"),
        ];
        let (keys, providers) = scripted_chain(&endpoints)?;
        let held = Mutex::new(None);
        let skipped = Mutex::new(SkippedEndpoints::default());
        let cache = Mutex::new(EndpointCache::default());
        let walk = walk_fallback_chain(
            &[0_u8; 32],
            keys.iter().copied(),
            &providers,
            &held,
            &skipped,
            &cache,
        );
        tokio::pin!(walk);
        let outcome = tokio::select! {
            outcome = &mut walk => outcome,
            _started = received => eyre::bail!("a fallback was contacted before the inclusion window"),
        };
        hanging.abort();
        assert!(matches!(outcome, ForwardOutcome::Delivered(_)));
        Ok(())
    }

    #[test]
    fn cached_providers_refuses_non_public_endpoints_but_keeps_public_ones() -> eyre::Result<()> {
        let forwarder = test_forwarder();
        // The public endpoint shares the slice with the refused ones, so a reject-everything
        // regression cannot pass this assertion.
        let public = (test_key(1), test_rpc("http://validator.example.com:8545")?);
        let rpcs = vec![
            public.clone(),
            (test_key(2), test_rpc("http://169.254.169.254/latest/meta-data/")?),
            (test_key(3), test_rpc("http://127.0.0.1:8545")?),
            (test_key(4), test_rpc("http://10.0.0.1:8545")?),
            (test_key(5), test_rpc("http://192.168.1.1:8545")?),
        ];

        let resolved = forwarder.cached_providers(&rpcs);

        // Only the public validator has a provider, and only its URL is cached.
        assert_eq!(resolved.keys().cloned().collect::<Vec<_>>(), vec![public.0]);
        assert_eq!(cached_urls(&forwarder), vec!["http://validator.example.com:8545/".to_string()]);
        // Every refused endpoint is recorded once so its warning is not repeated per seal.
        assert_eq!(refused_urls(&forwarder).len(), 4);
        Ok(())
    }

    #[test]
    fn cached_providers_never_caches_a_refused_endpoint() -> eyre::Result<()> {
        let forwarder = test_forwarder();
        let rpcs = vec![(test_key(1), test_rpc("http://10.0.0.1:8545")?)];

        // A refused endpoint is never cached, so a later seal re-runs the check rather than
        // serving a provider the policy already rejected.
        assert!(forwarder.cached_providers(&rpcs).is_empty());
        assert!(forwarder.cached_providers(&rpcs).is_empty());
        assert!(cached_urls(&forwarder).is_empty());
        // ... and the refusal is remembered once, so the operator warning does not repeat.
        assert_eq!(refused_urls(&forwarder), vec!["http://10.0.0.1:8545/".to_string()]);

        // Dropping the advertisement clears the record, so a re-advertisement warns again.
        assert!(forwarder.cached_providers(&[]).is_empty());
        assert!(refused_urls(&forwarder).is_empty());
        Ok(())
    }

    #[test]
    fn cached_providers_dials_private_endpoints_under_the_local_opt_in() -> eyre::Result<()> {
        // Single-host and docker-compose deployments advertise loopback legitimately.
        let forwarder = test_forwarder_with(ForwardTargetPolicy::AllowPrivate);
        let rpcs = vec![
            (test_key(1), test_rpc("http://127.0.0.1:8545")?),
            (test_key(2), test_rpc("http://10.0.0.1:8545")?),
        ];

        let resolved = forwarder.cached_providers(&rpcs);

        assert_eq!(resolved.len(), 2);
        assert_eq!(cached_urls(&forwarder).len(), 2);
        assert!(refused_urls(&forwarder).is_empty());
        Ok(())
    }

    #[test]
    fn public_only_refuses_every_non_global_host_form() -> eyre::Result<()> {
        // IPv4 special-purpose blocks.
        assert_eq!(refusal("http://127.0.0.1:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://127.255.255.254/")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://10.0.0.1:8545")?, RefusedTarget::PrivateUse);
        assert_eq!(refusal("http://172.16.0.1/")?, RefusedTarget::PrivateUse);
        assert_eq!(refusal("http://192.168.1.1:8545")?, RefusedTarget::PrivateUse);
        assert_eq!(refusal("http://169.254.169.254/latest/meta-data/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://0.0.0.0:8545")?, RefusedTarget::Unspecified);
        assert_eq!(refusal("http://0.1.2.3/")?, RefusedTarget::Unspecified);
        assert_eq!(refusal("http://100.64.0.1/")?, RefusedTarget::SharedAddressSpace);
        assert_eq!(refusal("http://100.127.255.255/")?, RefusedTarget::SharedAddressSpace);
        assert_eq!(refusal("http://224.0.0.1/")?, RefusedTarget::NotUnicast);
        assert_eq!(refusal("http://255.255.255.255/")?, RefusedTarget::NotUnicast);

        // Alternative IPv4 spellings the URL host parser normalizes before the check sees them.
        assert_eq!(refusal("http://2130706433/")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://0177.0.0.1/")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://0x7f.0.0.1/")?, RefusedTarget::Loopback);

        // IPv6 special-purpose blocks, including the IPv4-mapped spelling of a loopback address
        // that no IPv6 predicate catches.
        assert_eq!(refusal("http://[::1]:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://[::ffff:127.0.0.1]:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://[::ffff:10.0.0.1]/")?, RefusedTarget::PrivateUse);
        assert_eq!(refusal("http://[::ffff:169.254.169.254]/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://[::]/")?, RefusedTarget::Unspecified);
        assert_eq!(refusal("http://[fc00::1]/")?, RefusedTarget::UniqueLocal);
        assert_eq!(refusal("http://[fd12:3456::1]:8545")?, RefusedTarget::UniqueLocal);
        assert_eq!(refusal("http://[fe80::1]/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://[febf::1]/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://[ff02::1]/")?, RefusedTarget::NotUnicast);

        // Prefixes a translating gateway routes back to an embedded IPv4 destination, which
        // `Ipv6Addr::to_ipv4` does not recognize. `64:ff9b::a9fe:a9fe` is the cloud
        // instance-metadata address reached over NAT64.
        assert_eq!(refusal("http://[64:ff9b::a9fe:a9fe]/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://[64:ff9b::7f00:1]:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://[64:ff9b::a00:1]/")?, RefusedTarget::PrivateUse);
        assert_eq!(refusal("http://[2002:a9fe:a9fe::1]/")?, RefusedTarget::LinkLocal);
        assert_eq!(refusal("http://[2002:7f00:1::1]/")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://[2002:c0a8:101::1]/")?, RefusedTarget::PrivateUse);

        // Names reserved to resolve locally, in relative, absolute and subdomain form.
        assert_eq!(refusal("http://localhost:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://LocalHost:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://localhost./")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://validator.localhost:8545")?, RefusedTarget::Loopback);
        assert_eq!(refusal("http://validator.local:8545")?, RefusedTarget::LinkLocal);
        Ok(())
    }

    #[test]
    fn public_only_admits_public_hosts() -> eyre::Result<()> {
        // Public literals and hostnames must still resolve, or the filter is a blanket reject.
        // Each entry sits just outside a refused block, so an off-by-one in a mask shows up here.
        [
            "http://8.8.8.8:8545",
            "https://1.1.1.1/",
            "http://172.32.0.1/",      // just above the 172.16/12 private block
            "http://100.128.0.1/",     // just above the 100.64/10 shared block
            "http://169.253.0.1/",     // just below the 169.254/16 link-local block
            "http://126.255.255.255/", // just below 127/8
            "http://223.255.255.255/", // just below the 224/4 multicast block
            "https://validator.example.com:8545/",
            "http://[2001:4860:4860::8888]/",
            "http://[::ffff:8.8.8.8]/", // IPv4-mapped, but the mapped address is public
            "http://[64:ff9b::808:808]/", // NAT64, but the embedded address is public
            "http://[2002:808:808::1]/", // 6to4, but the embedded address is public
            "http://[64:ff9c::a9fe:a9fe]/", // not the NAT64 well-known prefix: not unmapped
            "http://[fbff::1]/",        // just below fc00::/7
            "http://[fe7f::1]/",        // just below fe80::/10
            "http://not-localhost.example.com/",
            "http://localhosting.example.com/",
        ]
        .into_iter()
        .try_for_each(|url| {
            let parsed: Url = url.parse()?;
            assert_eq!(
                ForwardTargetPolicy::PublicOnly.check(&parsed),
                Ok(()),
                "{url} must be accepted as a dial target"
            );
            eyre::Ok(())
        })
    }

    #[test]
    fn from_allow_private_defaults_to_public_only() {
        assert_eq!(ForwardTargetPolicy::from_allow_private(false), ForwardTargetPolicy::PublicOnly);
        assert_eq!(
            ForwardTargetPolicy::from_allow_private(true),
            ForwardTargetPolicy::AllowPrivate
        );
    }

    #[test]
    fn classify_server_error_maps_reth_rejections() -> eyre::Result<()> {
        // A duplicate ("already known", code -32000) is a delivery, not a failure to retry.
        assert_eq!(
            classify_server_error(-32000, "already known".to_string()),
            Disposition::Delivered
        );
        // A full pool (code -32003) could not judge the transaction: fall through to the next
        // validator, and a lone rejection elsewhere is no verdict.
        assert_eq!(
            classify_server_error(-32003, "txpool is full".to_string()),
            Disposition::Unjudged("txpool is full".to_string())
        );
        // An internal error (code -32603) could not judge it either.
        assert_eq!(
            classify_server_error(-32603, "database error".to_string()),
            Disposition::Unjudged("database error".to_string())
        );
        // Reth's -32003 catch-all is a judgment every validator repeats: the next validator is
        // still tried, but a lone rejection elsewhere stands.
        assert_eq!(
            classify_server_error(-32003, "insufficient funds for gas * price + value".to_string()),
            Disposition::TryNext("insufficient funds for gas * price + value".to_string())
        );
        // A considered rejection (nonce too low, code -32000) stops the fallback chain.
        assert!(matches!(
            classify_server_error(-32000, "nonce too low: next nonce 42, tx nonce 41".to_string()),
            Disposition::Rejected(_)
        ));
        Ok(())
    }

    /// Reth answers `-32000` for refusals that depend on one validator's pool contents or one
    /// operator's admission config. These are not verdicts on the transaction: the forward tries
    /// the next advertised validator instead of dropping the transaction as rejected. They are
    /// judgments the validator would repeat, though, not [`Disposition::Unjudged`].
    #[test]
    fn classify_server_error_tries_next_on_node_local_refusals() {
        [
            "transaction underpriced",
            "replacement transaction underpriced",
            "tx fee (2000000000000000000 wei) exceeds the configured cap (1000000000000000000 wei)",
            "address already reserved",
            // The scan is case-insensitive, matching the `already known` handling.
            "Transaction Underpriced",
        ]
        .into_iter()
        .for_each(|message| {
            assert_eq!(
                classify_server_error(-32000, message.to_string()),
                Disposition::TryNext(message.to_string())
            )
        });
        // An adjacent chain-wide verdict stays terminal: sharing words with a carve-out entry
        // is not a match.
        assert!(matches!(
            classify_server_error(-32000, "gas required exceeds allowance (21000)".to_string()),
            Disposition::Rejected(_)
        ));
        // The carve-out is scoped to code -32000: the same substring under another code (for
        // example a revert reason echoed under reth's code 3) stays terminal.
        assert!(matches!(
            classify_server_error(3, "execution reverted: transaction underpriced".to_string()),
            Disposition::Rejected(_)
        ));
    }

    /// With no advertised endpoint, or with only endpoints the policy refuses, the batch is
    /// not admitted: `forward_txns` returns `false` so the caller keeps its transactions.
    #[test]
    fn forward_txns_refuses_when_no_endpoint_is_usable() -> eyre::Result<()> {
        let forwarder = test_forwarder();

        // No committee validator has advertised an endpoint.
        assert!(!forwarder.forward_txns(vec![vec![0u8; 8]], vec![test_key(1)], vec![]));

        // The only advertised endpoint is private, so the `PublicOnly` policy refuses it and
        // no provider resolves.
        let refused = vec![(test_key(1), test_rpc("http://10.0.0.1:8545")?)];
        assert!(!forwarder.forward_txns(vec![vec![0u8; 8]], vec![test_key(1)], refused));
        Ok(())
    }

    /// One public advertised endpoint resolves a provider, so the batch is admitted to a
    /// forward task and `forward_txns` returns `true`. Admission is not delivery: the
    /// background task is free to fail and is not awaited here.
    #[tokio::test]
    async fn forward_txns_admits_when_a_provider_resolves() -> eyre::Result<()> {
        // Keep the task manager alive so the spawned forward task is tracked normally.
        let task_manager = TaskManager::default();
        let forwarder = WorkerRpcForwarder::new(
            task_manager.get_spawner(),
            ForwardTargetPolicy::PublicOnly,
            None,
        );
        let rpcs = vec![(test_key(1), test_rpc("http://validator.example.com:8545")?)];

        assert!(forwarder.forward_txns(vec![vec![0u8; 8]], vec![test_key(1)], rpcs));
        Ok(())
    }

    /// An endpoint that fails at the connection level is demoted when its forward task ends,
    /// so the next batch against the same advertisement is refused (`forward_txns` returns
    /// `false` and the caller keeps its transactions) instead of being admitted against an
    /// endpoint that just proved dead (issue #1145).
    #[tokio::test]
    async fn forward_txns_demotes_an_unreachable_endpoint_then_refuses_the_next_batch(
    ) -> eyre::Result<()> {
        // A port with nothing behind it: the URL resolves (so the first batch is admitted)
        // and the send then fails with a transport error and no server response, which is
        // the connection-level failure that demotes.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = closed.local_addr()?;
        drop(closed);

        // The manager outlives the forward: dropping it would shut the spawned task down
        // before it could record the demotion.
        let manager = TaskManager::default();
        // `AllowPrivate`: the fixture endpoint is a loopback socket, which the shipped default
        // policy would refuse before the demotion under test was ever reached.
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::AllowPrivate, None);
        let endpoint = format!("http://{addr}");
        let rpcs = vec![(test_key(1), test_rpc(&endpoint)?)];

        // The first batch is admitted: admission counts an endpoint as usable the moment its
        // URL resolves, because the lazy HTTP client has not dialed yet.
        assert!(forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs.clone()));

        // Draining every permit can only complete once the forward task has dropped the one
        // it took, and the task records the demotion before releasing its permit.
        let drained = timeout(
            Duration::from_secs(30),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await;
        assert!(drained.is_ok(), "forward task never released its permit");
        // Return the drained permits so the next admission attempt is not refused for
        // capacity, which would pass the assertion below for the wrong reason.
        drop(drained);

        // The demotion names the endpoint, under the exact (normalized) key the cache uses.
        assert_eq!(demoted_urls(&forwarder), vec![test_rpc(&endpoint)?.http.to_string()]);

        // The same advertisement now resolves no usable endpoint: the batch is refused.
        assert!(!forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs));
        Ok(())
    }

    /// A demoted endpoint re-enters admission once [`UNREACHABLE_COOLDOWN`] elapses: batches
    /// sealed inside the window are refused so the caller keeps its transactions, and the
    /// first seal after the window is admitted again. Time is virtual here, so the test
    /// measures the whole window without waiting for it.
    #[tokio::test(start_paused = true)]
    async fn demoted_endpoint_reenters_admission_after_the_cooldown() -> eyre::Result<()> {
        // Keep the task manager alive so the re-admitted forward task is tracked normally.
        let manager = TaskManager::default();
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::PublicOnly, None);
        // The exact key the cache stores: URL parsing normalizes the advertisement (say, a
        // trailing slash), so the key is computed from the parsed URL, never hand-written.
        let rpc = test_rpc("http://validator.example.com:8545")?;
        let advertised = rpc.http.to_string();
        let rpcs = vec![(test_key(1), rpc)];
        forwarder
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .unreachable
            .insert(advertised, Instant::now());

        // Inside the cooldown the only advertised endpoint sits out admission: refused.
        assert!(!forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs.clone()));

        // Past the cooldown the demotion expires and the same advertisement is admitted.
        tokio::time::advance(UNREACHABLE_COOLDOWN + Duration::from_secs(1)).await;
        assert!(forwarder.forward_txns(vec![vec![0_u8; 32]], vec![test_key(1)], rpcs));
        Ok(())
    }

    /// A batch is refused, so the caller keeps its transactions, only while every endpoint is
    /// paused. Another endpoint, or the end of the pause, admits it again. The endpoints are never
    /// dialed: each forward task is dropped unpolled.
    #[tokio::test(start_paused = true)]
    async fn a_batch_is_refused_only_while_every_endpoint_is_paused() -> eyre::Result<()> {
        let manager = TaskManager::default();
        let busy = test_rpc("http://busy.example.com:8545")?;
        let other = test_rpc("http://other.example.com:8545")?;
        let keys = vec![test_key(1), test_key(2)];
        let only = vec![(keys[0], busy.clone())];
        let both = vec![(keys[0], busy.clone()), (keys[1], other)];
        let batch = || vec![vec![0_u8; 32]];
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::PublicOnly, None);

        lock(&forwarder.cache).pause_endpoint(busy.http.as_str(), Instant::now(), None);
        assert!(!forwarder.forward_txns(batch(), keys.clone(), only.clone()));
        assert_eq!(cached_urls(&forwarder), [busy.http.to_string()], "a paused endpoint is kept");
        tokio::time::advance(BUSY_PAUSE).await;
        assert!(forwarder.forward_txns(batch(), keys.clone(), only));

        lock(&forwarder.cache).pause_endpoint(busy.http.as_str(), Instant::now(), None);
        assert!(forwarder.forward_txns(batch(), keys, both));
        Ok(())
    }

    /// A pause outlives its end for a while, for a further busy answer to extend, and then is
    /// forgotten, as it is when the endpoint is no longer advertised.
    #[tokio::test(start_paused = true)]
    async fn a_pause_is_forgotten_when_long_over_or_no_longer_advertised() -> eyre::Result<()> {
        let forwarder = test_forwarder();
        let busy = test_rpc("https://busy.example.com:8545")?;
        let other = test_rpc("https://other.example.com:8545")?;
        let both = [(test_key(1), busy.clone()), (test_key(2), other)];
        let pause = || {
            lock(&forwarder.cache).pause_endpoint(busy.http.as_str(), Instant::now(), None);
        };
        let pauses = || {
            forwarder.cached_providers(&both);
            lock(&forwarder.cache).busy.values().map(|pause| pause.length).collect::<Vec<_>>()
        };

        pause();
        tokio::time::advance(BUSY_PAUSE).await;
        assert_eq!(pauses(), [BUSY_PAUSE], "the pause must outlive its end to be extended");
        pause();
        assert_eq!(pauses(), [BUSY_PAUSE * 2]);
        // a send from just before the pause can still end up to its timeout later
        let last = Duration::from_millis(1);
        tokio::time::advance(BUSY_PAUSE * 2 + FORWARD_SEND_TIMEOUT - last).await;
        assert_eq!(pauses(), [BUSY_PAUSE * 2]);
        tokio::time::advance(last).await;
        assert!(pauses().is_empty(), "a pause long over must be forgotten");

        pause();
        forwarder.cached_providers(&both[1..]);
        assert!(pauses().is_empty(), "an endpoint no longer advertised must be forgotten");
        Ok(())
    }

    /// The shuffle is a permutation: no entry is ever dropped or duplicated, and the order
    /// actually moves. Deliberately not an exact-order assertion - rand documents `StdRng`'s
    /// and the shuffle's algorithms as free to change in any release.
    #[test]
    fn shuffled_fallbacks_permutes_without_losing_entries() {
        let keys: Vec<_> = (1..=8).map(test_key).collect();
        let expected: BTreeSet<_> = keys.iter().copied().collect();
        let mut rng = StdRng::seed_from_u64(1277);
        let shuffles: Vec<_> =
            (0..64).map(|_| shuffled_fallbacks(keys.clone(), &mut rng)).collect();
        shuffles.iter().for_each(|shuffled| {
            assert_eq!(shuffled.len(), keys.len(), "a shuffle changed the fallback count");
            assert_eq!(
                shuffled.iter().copied().collect::<BTreeSet<_>>(),
                expected,
                "a shuffle dropped or duplicated a fallback"
            );
        });
        assert!(
            shuffles.iter().any(|shuffled| *shuffled != keys),
            "64 shuffles of 8 keys never left input order"
        );
        assert!(shuffled_fallbacks(Vec::new(), &mut rng).is_empty());
    }

    /// The fallbacks dialed vary across forwards: the shuffle, not the key sort, picks the
    /// first validator that receives each transaction.
    ///
    /// Three counting endpoints and 64 single-transaction forwards whose transaction
    /// recovers no owner. Each forward shuffles afresh and delivers to its first fallback,
    /// so together the dials must reach every endpoint. Without the shuffle all
    /// 64 forwards land on the same endpoint. A uniform shuffle leaves some endpoint
    /// undialed with chance at most 3 * (2/3)^64, under 1e-10: not a pinned
    /// counter's certainty, but far below any infrastructure failure rate, and each
    /// forward holds one instant local dial, so no timing budget couples in either.
    #[tokio::test]
    async fn spawned_forwards_spread_single_dials_across_fallbacks() -> eyre::Result<()> {
        let (url_one, hits_one) = counting_ok_endpoint()?;
        let (url_two, hits_two) = counting_ok_endpoint()?;
        let (url_three, hits_three) = counting_ok_endpoint()?;
        let manager = TaskManager::default();
        // `AllowPrivate`: the fixture endpoints are loopback sockets, which the shipped
        // default policy would refuse before the shuffle under test was ever reached.
        let forwarder =
            WorkerRpcForwarder::new(manager.get_spawner(), ForwardTargetPolicy::AllowPrivate, None);
        let keys = vec![test_key(1), test_key(2), test_key(3)];
        let urls = [url_one, url_two, url_three];
        let rpcs = keys
            .iter()
            .zip(urls.iter())
            .map(|(key, url)| test_rpc(url).map(|rpc| (*key, rpc)))
            .collect::<eyre::Result<Vec<_>>>()?;

        // 64 one-transaction forwards: no owner is recovered from the zeroed bytes, so each
        // forward's first fallback takes one dial. 64 is also
        // [`MAX_CONCURRENT_FORWARDS`], so even a worst case of all forwards in flight at
        // once sheds nothing. The permit drain is what awaits the spawned tasks (capacity
        // only returns when a forward finishes).
        (0..64).for_each(|_| {
            assert!(forwarder.forward_txns(vec![vec![0_u8; 32]], keys.clone(), rpcs.clone()));
        });
        let drained = timeout(
            Duration::from_secs(30),
            Arc::clone(&forwarder.forwards_in_flight).acquire_many_owned(max_permits()),
        )
        .await??;
        drop(drained);

        let counts = [
            hits_one.load(Ordering::Relaxed),
            hits_two.load(Ordering::Relaxed),
            hits_three.load(Ordering::Relaxed),
        ];
        assert_eq!(counts.iter().sum::<usize>(), 64, "every delivery stops at one dial");
        assert!(counts.iter().all(|count| *count > 0), "an endpoint was never dialed: {counts:?}");
        Ok(())
    }
}
