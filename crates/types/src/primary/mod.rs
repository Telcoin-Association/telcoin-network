//! Primary types used for consensus.

use std::{
    fmt,
    time::{Duration, SystemTime},
};
mod block;
mod certificate;
mod epoch;
mod header;
mod info;
mod node_mode;
mod output;
mod reputation;
mod seed_chain;
mod vote;

pub use block::*;
pub use certificate::*;
pub use epoch::*;
pub use header::*;
pub use info::*;
pub use node_mode::*;
pub use output::*;
pub use reputation::*;
pub use seed_chain::*;
pub use vote::*;

/// The default primary udp port for consensus messages.
pub const DEFAULT_PRIMARY_PORT: u16 = 44894;

/// 33% of nodes can be labelled as "bad".  This means no more than 33% of the committee can be
/// considered bad nodes and at least 33% of the committee should be considered "good" nodes.  This
/// can be violated only in some extreme edge cases where scores/number of nodes require it.  Note
/// that nodes will NOT be considered "bad" unless they actually have low reputation relative to the
/// other nodes.  The bad list is expected to be empty except in the case of node(s) being down or
/// having bad connectivity, etc.  Also note that nodes with the same reputation will wind up on the
/// same list (good or bad) not unfairly be punished while another node is rewarded.
pub const DEFAULT_BAD_NODES_STAKE_THRESHOLD: u64 = 33;

/// Maximum garbage-collection depth, in consensus rounds, that the protocol supports.
///
/// This is the garbage-collection horizon, not the depth a commit actually reaches: `order_dag`
/// descends only to `gc_round + 1` and additionally skips any round already committed per
/// authority, so a `CommittedSubDag` is usually only a handful of rounds deep (a leader commits
/// every couple of rounds).  It serves purely as a safe ceiling: because no certificate at or below
/// `gc_round` can ever be linked into a commit, no sub-DAG can span more than this many rounds, a
/// deliberately loose over-estimate that holds regardless of commit cadence.  A node's configured
/// `gc_depth` is validated against this ceiling by `Parameters::validate`, and the consensus-pack
/// reconstruction bound (`max_batches_per_output`) is derived from it as a conservative
/// over-estimate, so raising this value requires re-deriving that bound.
pub const MAX_GC_DEPTH: Round = 50;

/// Rounds subtracted from a node's configured `gc_depth` when the consensus network handler
/// computes its "activity window", the number of rounds a node's committed round may trail an
/// incoming round before it steps back as too far behind to be an active voter.
///
/// The buffer makes a node go inactive *before* it rides the garbage-collection horizon exactly,
/// where subtle races live.  Because the window is `gc_depth - GC_ACTIVITY_BUFFER`, a configured
/// `gc_depth` at or below this buffer collapses the window to zero and wedges the node inactive
/// during normal operation.  `Parameters::validate_operational_floors` therefore requires
/// `gc_depth > GC_ACTIVITY_BUFFER` at the production startup entry points, keeping the floor
/// coupled to the buffer so the two can never drift apart.
pub const GC_ACTIVITY_BUFFER: Round = 10;

/// The activity window for a configured `gc_depth`: `gc_depth - GC_ACTIVITY_BUFFER`, saturating.
///
/// An active CVV whose committed round (or executed round, when that is higher) trails an incoming
/// round by more than this many rounds steps back to `CvvInactive` (the consensus network handler's
/// `behind_consensus`).  Consensus commits without waiting for local execution, so the window
/// measures how far the node's commits lag the committee, not how far its execution lags: execution
/// may trail the committed round by up to [`MAX_COMMIT_RUN_AHEAD_ROUNDS`] without a demotion.  The
/// subtraction saturates so a test fixture with a `gc_depth` at or below the buffer gets a zero
/// window instead of an underflow; production startup rejects that configuration.
pub const fn gc_activity_window(gc_depth: Round) -> Round {
    gc_depth.saturating_sub(GC_ACTIVITY_BUFFER)
}

/// The rejoin window for a configured `gc_depth`: half of [`gc_activity_window`].
///
/// A catching-up CVV may rejoin consensus once the output it just handled trails the newest known
/// consensus header by at most this many rounds.  Promotion sits at half the activity window, not
/// at its edge, so the rounds the committee advances while the node restarts its epoch tasks stay
/// inside the window and the rejoined node is not demoted again at once.  With a `gc_depth` of 50
/// this is 20 rounds.  A zero activity window gives a zero rejoin window, which only promotes a
/// node that has reached the round of the newest known header.
pub const fn rejoin_round_window(gc_depth: Round) -> Round {
    gc_activity_window(gc_depth) / 2
}

/// How long after a rejoin an active CVV holds its activity-window demotion.
///
/// A catching-up CVV is promoted once the output it handled is within [`rejoin_round_window`] of
/// the newest known header, and restarts its epoch tasks from the committed round in its pack.
/// That round only advances once the DAG above it is refilled from peers, so until then incoming
/// certificates can lie past the activity window ([`gc_activity_window`]) and would demote the
/// node before it commits once. The grace covers the fetches that those certificates' missing
/// parents start and the commits that follow once the DAG is whole: thirty seconds is about 60
/// rounds at two rounds a second. It does not wait for the certificate fetcher's fallback kick:
/// the promotion is stamped before the epoch tasks restart, and the fallback timer (the sync
/// config's `max_consenus_round_timeout`, 30 seconds by default) starts only in the restarted
/// primary, so its first kick lands after the grace has ended.
///
/// Only the activity-window demotion is held, and only while the incoming round leads the node's
/// committed round by at most `ROUNDS_TO_KEEP - gc_depth` rounds ([`ROUNDS_TO_KEEP`]): past that,
/// peers have pruned rounds the rebuild needs and holding cannot help. A node an epoch behind is
/// demoted at once.
pub const REJOIN_DEMOTION_GRACE: Duration = Duration::from_secs(30);

/// Failed promotions back to an active CVV a catching-up node takes in one epoch before it stops
/// trying.
///
/// In the bench data a third promotion within one epoch has never succeeded: whatever demoted the
/// node twice demotes it again, and every round trip costs the committee a member that proposes
/// without committing. After two failures, the node keeps following consensus as an inactive CVV
/// until the epoch boundary. The rejoin count is keyed by epoch, so the key alone starts the next
/// epoch at zero; the sticky inactive entry into that epoch also resets it, as a second safeguard.
///
/// Only failed promotions count. A promotion fails when the node is demoted again inside the
/// rejoin grace ([`REJOIN_DEMOTION_GRACE`]), including a demotion the grace held that took effect
/// when the grace ended. A promotion that holds past the grace never counts, so the demotions a
/// node takes later in the epoch, after rejoins that worked, do not use up its attempts.
///
/// The cap neither refuses a rejoin on a stalled consensus head ([`REJOIN_STALLED_HEAD_AFTER`])
/// nor counts it when it fails: refusing it would keep a committee halted below quorum for the
/// rest of the epoch. That rule backs off instead.
pub const MAX_REJOIN_ATTEMPTS_PER_EPOCH: u32 = 2;

/// How long a catching-up CVV must watch the consensus head stall, at a header it has replayed,
/// before it rejoins consensus without waiting for a fresher one.
///
/// A catching-up CVV normally rejoins only on a fresh head, a header committed a few seconds ago,
/// so that a stale record cannot promote a node that has not caught up. But a committee commits
/// only while a quorum of its members is active. If this node's demotion left fewer than a quorum
/// active, no new output arrives, the newest header only ages and the freshness rule can never be
/// met: without another path the committee stays halted until an operator restarts an inactive
/// member. So while it is inactive the node also checks on a timer, and rejoins whatever the
/// header's age once all of these hold:
/// - the newest header it knows is at least this old, and has stayed its newest for at least this
///   long since the node started catching up. The node must watch the stall itself: its header
///   watch moves only with its own saves while it is active, so right after a demotion the header
///   reads old however fast the committee commits;
/// - no peer advertises a newer consensus number. A number heard before the demotion counts too.
///   State sync fetches it when the node starts catching up, and each check whose newest header has
///   not moved for a check interval asks for the outputs up to it again, so a lost fetch does not
///   hold the node below a frontier no later gossip will move;
/// - the node has replayed everything up to that header, so nothing is left to catch up;
/// - the header is in the node's epoch, or is the final header of the epoch before it (a committee
///   that halted at the start of an epoch, where every member starts with an empty DAG).
///
/// A loaded committee that still commits moves the node's header watch and the advertised number
/// well inside this time: twenty seconds is about forty rounds at two rounds a second. The idle
/// margin is thin. Without transactions a primary proposes once per `max_header_delay` (2.5 s by
/// default), so an idle committee commits about four times in twenty seconds, and three absent
/// leaders in a row (possible with f = 3 at n = 10) leave about twenty seconds without a commit. A
/// node can then rejoin through this rule while the committee still commits. That is harmless,
/// because the node has replayed up to the frontier and joins as a current member, but such a
/// rejoin bypasses the cap.
///
/// The rejoin cap ([`MAX_REJOIN_ATTEMPTS_PER_EPOCH`]) neither refuses this rejoin nor counts it.
/// Instead the stall the node must watch doubles with each such rejoin that fails in the epoch, up
/// to eight times this. If the node was only cut off and the committee moved on without it, a
/// certificate it receives after the rejoin demotes it again: at once when the node trails by more
/// than `ROUNDS_TO_KEEP - gc_depth` rounds, otherwise when the rejoin grace
/// ([`REJOIN_DEMOTION_GRACE`]) ends, up to thirty seconds later.
pub const REJOIN_STALLED_HEAD_AFTER: Duration = Duration::from_secs(20);

/// Rounds of certificates the certificate store keeps below the newest round it writes.
///
/// Each certificate write prunes every round below `H - ROUNDS_TO_KEEP`, where `H` is the round
/// just written; the store's head runs 2 to 10 rounds past the newest committed header. Peers
/// serve certificates only from this window, so it bounds how far behind a validator may restart
/// consensus and still rebuild its DAG. A validator restarting from its last handled leader round
/// `C` (a rejoin after catching up, or a restart) sets its GC round to `C - gc_depth`. Its
/// certificate manager accepts a fetched certificate above `C - gc_depth + 1` only once the
/// certificate's parents are accepted, and Bullshark's `check_parents` needs the same rounds, so
/// every round from `C - gc_depth + 1` up must still exist on some peer. A round pruned on every
/// peer parks all the fetched certificates above it: nothing commits, and the node is demoted
/// again.
///
/// The rebuild is therefore complete while `H - C <= ROUNDS_TO_KEEP - gc_depth + 1`. The rejoin
/// rule promotes once `C` trails the newest header by at most [`rejoin_round_window`] (20 rounds
/// at `gc_depth` 50), so `H - C` reaches about 30 by the time the rejoined node fetches, and an
/// active node trails by up to [`gc_activity_window`] (40 rounds) before it is demoted. Inside the
/// rejoin grace ([`REJOIN_DEMOTION_GRACE`]) that demotion is held only while the node trails by
/// at most `ROUNDS_TO_KEEP - gc_depth` rounds (78 at `gc_depth` 50), within this bound. With the
/// former value of 64 the rebuild failed once `H - C` reached 16; 128 holds up to an `H - C` of
/// 79 at `gc_depth` 50. The cost is about twice the store's live footprint; the pruning cadence
/// is unchanged.
///
/// `Parameters::validate_operational_floors` requires
/// `gc_depth + gc_activity_window(gc_depth) + RETENTION_SLACK <= ROUNDS_TO_KEEP` (100 <= 128 at
/// `gc_depth` 50), which refuses any `gc_depth` above 64.
pub const ROUNDS_TO_KEEP: Round = 128;

/// The rounds a validator can trail the committee by and still rebuild its DAG from peers:
/// `ROUNDS_TO_KEEP - gc_depth`, saturating (78 at a `gc_depth` of 50). See [`ROUNDS_TO_KEEP`].
///
/// The consensus network handler holds a promoted node's activity-window demotion only inside this
/// bound ([`REJOIN_DEMOTION_GRACE`]), and demotes a node that has not yet executed an output of the
/// committee's epoch only past it, counted from that epoch's first round.
pub const fn dag_rebuild_window(gc_depth: Round) -> Round {
    ROUNDS_TO_KEEP.saturating_sub(gc_depth)
}

/// Rounds of certificate retention reserved beyond `gc_depth + gc_activity_window(gc_depth)`.
///
/// A node's lag is measured against the round of an incoming certificate or of the newest header,
/// while the certificate store prunes from the highest round it has written, which can run up to
/// about 10 rounds further ahead. See [`ROUNDS_TO_KEEP`].
pub const RETENTION_SLACK: Round = 10;

/// Maximum number of rounds a committed leader may run ahead of the leader round this node has
/// executed before the consensus task holds its next commit.
///
/// Consensus commits sub-dags without waiting for local execution; the fork check against each
/// leader's execution block runs in the executor's subscriber, which saves an output only after
/// that check passes.  On a validator whose execution is slower than the committee's, the
/// committed round therefore leads the executed round, and this bound caps that lead.  Committed
/// sub-dags carry headers only, so the bound holds at most about 500 of them (one leader every
/// two rounds) between consensus and execution.  It equals the certificate validator's default
/// `max_diff_between_external_cert_round_and_highest_local_round`, about eight minutes at two
/// rounds a second.  While a commit is held the committed round stops advancing, so a node whose
/// execution falls this far behind is demoted by the activity window ([`gc_activity_window`]).
/// Rounds restart at every epoch, so until the first output of a new epoch executes, the executed
/// round still reads the previous epoch's last leader round and the bound does not hold a commit.
pub const MAX_COMMIT_RUN_AHEAD_ROUNDS: Round = 1_000;

/// Maximum number of batch digests a single primary `Header` may reference.
///
/// The proposer caps its own headers at the configured `max_header_num_of_batches`, and
/// `Header::validate` rejects any inbound header that exceeds this protocol ceiling, so the
/// per-header batch count is a genuine consensus invariant rather than a proposer-only convention.
/// Together with [`MAX_GC_DEPTH`] and the committee size it bounds the number of unique batches a
/// committed `ConsensusOutput` can contain, which the consensus-pack reader relies on to
/// reconstruct every executed output.
pub const MAX_HEADER_NUM_OF_BATCHES: usize = 10;

/// The round number.
/// Becomes the lower 32 bits of a nonce (with epoch the high bits).
pub type Round = u32;

/// The epoch UNIX timestamp in seconds.
pub type TimestampSec = u64;

/// A UNIX timestamp in milliseconds.
///
/// This is an in-memory type only: it deliberately has no serde implementation, so it cannot be
/// serialized directly into a network message or database record.  Encoded structures carry a
/// [`TimestampSec`] plus a separate `u16` millisecond field instead.  Storing milliseconds in an
/// existing seconds field would still decode on a binary that predates the change and be misread
/// by a factor of 1000; an added field makes such a binary fail to decode loudly instead.
///
/// Construction and addition saturate at `u64::MAX` instead of wrapping or panicking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimestampMs(u64);

impl TimestampMs {
    /// Creates a timestamp from a count of milliseconds since the UNIX epoch.
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    /// Creates a timestamp from whole seconds and a millisecond offset within that second.
    ///
    /// The result saturates at `u64::MAX`.  `millis` is not range-checked: a value above 999
    /// carries into the seconds, so callers decoding untrusted input must reject out-of-range
    /// values before calling this.
    pub fn from_parts(secs: TimestampSec, millis: u16) -> Self {
        Self(secs.saturating_mul(1000).saturating_add(u64::from(millis)))
    }

    /// Returns the number of milliseconds since the UNIX epoch.
    pub const fn as_millis(self) -> u64 {
        self.0
    }

    /// Returns the whole seconds since the UNIX epoch, rounded down.
    pub const fn secs(self) -> TimestampSec {
        self.0 / 1000
    }

    /// Returns the millisecond offset within the timestamp's second, always in `0..1000`.
    pub const fn subsec_millis(self) -> u16 {
        // the remainder is below 1000, so the cast cannot truncate
        (self.0 % 1000) as u16
    }

    /// Returns the time elapsed between this timestamp and [`now_ms`].
    ///
    /// A timestamp in the future yields [`Duration::ZERO`].
    pub fn elapsed(self) -> Duration {
        Duration::from_millis(now_ms().0.saturating_sub(self.0))
    }

    /// Returns this timestamp advanced by `ms` milliseconds, saturating at `u64::MAX`.
    pub fn saturating_add_millis(self, ms: u64) -> Self {
        Self(self.0.saturating_add(ms))
    }
}

impl fmt::Display for TimestampMs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// Timestamp trait for calculating the amount of time that elapsed between
/// timestamp and "now".
pub trait Timestamp {
    /// Returns the time elapsed between the timestamp
    /// and "now". The result is a Duration.
    fn elapsed(&self) -> Duration;
}

impl Timestamp for TimestampSec {
    fn elapsed(&self) -> Duration {
        let diff = now().saturating_sub(*self);
        Duration::from_secs(diff)
    }
}

impl Timestamp for TimestampMs {
    fn elapsed(&self) -> Duration {
        // path syntax resolves to the inherent method, not back into this trait method
        TimestampMs::elapsed(*self)
    }
}

/// Round `d` up to whole seconds.
///
/// Used wherever a sub-second duration is compared against second-granularity timestamps
/// (the voter's drift check for epochs without sub-second timestamps and the config check that
/// budgets it): a whole-second timestamp cannot express a sub-second lead, so the 250 ms default
/// tolerance admits a header up to 1 s ahead there.
pub fn ceil_secs(d: Duration) -> u64 {
    d.as_secs().saturating_add(u64::from(d.subsec_nanos() != 0))
}

/// Returns the current time expressed as UNIX
/// timestamp in seconds.
///
/// Computed as `now_ms().secs()`, so seconds and milliseconds readings share one clock source and
/// the same floor rounding.
pub fn now() -> TimestampSec {
    now_ms().secs()
}

/// Returns the current time expressed as UNIX timestamp in milliseconds.
///
/// A build with `test-utils` shifts the reading by the signed millisecond offset in
/// `TN_TEST_CLOCK_OFFSET_MS` so e2e tests can skew one node's clock. Without that feature this is
/// the system clock, unshifted.
pub fn now_ms() -> TimestampMs {
    let now = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        // a u64 holds epoch milliseconds for roughly 584 million years, so the cast cannot
        // truncate in practice
        Ok(n) => TimestampMs::from_millis(n.as_millis() as u64),
        Err(_) => panic!("SystemTime before UNIX EPOCH!"),
    };
    #[cfg(feature = "test-utils")]
    let now = apply_clock_offset(now, test_clock_offset_ms());
    now
}

/// Test-only offset, in signed milliseconds, that [`now_ms`] adds to the system clock, read once
/// from `TN_TEST_CLOCK_OFFSET_MS`.
///
/// It exists for e2e clock-skew tests. Every node of an e2e run reads the same host clock, so
/// without it the voter's drift checks and the proposer's wait for its parents' timestamps never
/// see one node's clock lead or lag another's. The value models a validator whose wall clock is
/// off by that amount: positive runs the node's clock ahead of its peers', negative behind. The
/// shift applies inside [`now_ms`], so [`now`], both `elapsed` implementations and every caller of
/// those follow it. Clocks read without going through [`now_ms`] (monotonic `Instant`s, direct
/// `SystemTime` reads, log timestamps) are not shifted.
///
/// The e2e harness sets it per spawned node and never exports it process-wide: a child process
/// inherits the harness's environment, so an exported value would skew every node rather than
/// the one under test. It is an environment variable for the same reason the fork-epoch overrides
/// in `crate::forks` are: spawned nodes share no memory with the harness.
///
/// Unset means no offset. A value that does not parse as an `i64` is ignored with a warning,
/// leaving the clock unshifted (see [`parse_clock_offset_ms`]). The shifted time saturates at 0
/// and at `u64::MAX` (see [`apply_clock_offset`]). The first read of a valid non-zero offset logs
/// it once at info level, so an e2e test can prove the binary it runs carries this hook. Compiled
/// out entirely without `test-utils`; like the fork-epoch overrides, a node-scoped release build
/// lacks it and a workspace-root build without `-p` has it.
#[cfg(feature = "test-utils")]
fn test_clock_offset_ms() -> i64 {
    static OFFSET: std::sync::OnceLock<i64> = std::sync::OnceLock::new();
    *OFFSET.get_or_init(|| {
        // a non-unicode value is lossily converted so it is warned about rather than read as unset
        let raw = std::env::var_os("TN_TEST_CLOCK_OFFSET_MS");
        let offset_ms =
            parse_clock_offset_ms(raw.as_deref().map(|raw| raw.to_string_lossy()).as_deref());
        if offset_ms != 0 {
            tracing::info!(target: "tn::consensus", offset_ms, "test clock offset applied");
        }
        offset_ms
    })
}

/// Parses a `TN_TEST_CLOCK_OFFSET_MS` value into signed milliseconds.
///
/// `None` (the variable is unset) yields 0. Surrounding whitespace is trimmed and a leading `+`
/// is accepted. A value that does not parse as an `i64` logs a warning and yields 0, so a typo
/// leaves the clock unshifted rather than skewing it by a guess.
#[cfg(feature = "test-utils")]
fn parse_clock_offset_ms(raw: Option<&str>) -> i64 {
    let Some(raw) = raw else {
        return 0;
    };
    raw.trim().parse().unwrap_or_else(|err| {
        tracing::warn!(
            target: "tn::consensus",
            value = ?raw,
            %err,
            "ignoring TN_TEST_CLOCK_OFFSET_MS: not a signed integer of milliseconds; the clock stays unshifted",
        );
        0
    })
}

/// Shifts `now` by `offset_ms` milliseconds, saturating at 0 and at `u64::MAX`.
#[cfg(feature = "test-utils")]
fn apply_clock_offset(now: TimestampMs, offset_ms: i64) -> TimestampMs {
    TimestampMs::from_millis(now.as_millis().saturating_add_signed(offset_ms))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_ms_splits_into_secs_and_subsec_millis() {
        let t = TimestampMs::from_millis(3999);
        assert_eq!(t.secs(), 3);
        assert_eq!(t.subsec_millis(), 999);
        assert_eq!(TimestampMs::from_parts(3, 999).as_millis(), 3999);
    }

    #[test]
    fn timestamp_ms_saturates_instead_of_overflowing() {
        // overflow in the seconds multiplication
        assert_eq!(TimestampMs::from_parts(u64::MAX, 999).as_millis(), u64::MAX);
        // multiplication fits, the millisecond addition overflows
        assert_eq!(TimestampMs::from_parts(u64::MAX / 1000, 999).as_millis(), u64::MAX);
        assert_eq!(
            TimestampMs::from_millis(1).saturating_add_millis(u64::MAX).as_millis(),
            u64::MAX
        );
    }

    #[test]
    fn timestamp_ms_round_trips_through_parts() {
        for ms in [0, 999, 1000, 3999, u64::MAX - 1, u64::MAX] {
            let t = TimestampMs::from_millis(ms);
            assert_eq!(TimestampMs::from_parts(t.secs(), t.subsec_millis()), t, "ms = {ms}");
        }
    }

    #[test]
    fn timestamp_now_is_seconds_of_now_ms() {
        // bracketing with two millisecond reads tolerates the second rolling over between calls
        let before = now_ms().secs();
        let secs = now();
        let after = now_ms().secs();
        assert!(before <= secs && secs <= after, "{before} <= {secs} <= {after}");
    }

    #[test]
    fn timestamp_ms_display_prints_raw_millis() {
        assert_eq!(TimestampMs::from_millis(3999).to_string(), "3999");
    }

    #[test]
    fn timestamp_ms_orders_by_millis() {
        assert!(TimestampMs::from_millis(1000) < TimestampMs::from_millis(1001));
        assert!(TimestampMs::from_parts(1, 999) < TimestampMs::from_parts(2, 0));
    }

    #[test]
    fn timestamp_ms_elapsed_saturates_for_future() {
        let future = now_ms().saturating_add_millis(60_000);
        assert_eq!(future.elapsed(), Duration::ZERO);
        assert_eq!(Timestamp::elapsed(&future), Duration::ZERO);

        let past = TimestampMs::from_millis(0);
        assert!(past.elapsed() > Duration::ZERO);
        assert!(Timestamp::elapsed(&past) > Duration::ZERO);
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn clock_offset_parse_unset_is_zero() {
        assert_eq!(parse_clock_offset_ms(None), 0);
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn clock_offset_parse_reads_signed_millis() {
        for (raw, expected) in [
            ("+250", 250),
            ("250", 250),
            ("-2000", -2000),
            ("0", 0),
            (" -2000\n", -2000),
            ("9223372036854775807", i64::MAX),
            ("-9223372036854775808", i64::MIN),
        ] {
            assert_eq!(parse_clock_offset_ms(Some(raw)), expected, "raw = {raw:?}");
        }
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn clock_offset_parse_ignores_garbage() {
        // units, fractions, hex and out-of-range values must not shift the clock by a guess; the
        // replacement character is what a non-unicode value becomes in the reader's lossy read
        for raw in [
            "garbage",
            "",
            "  ",
            "250ms",
            "2s",
            "1.5",
            "+-250",
            "0x10",
            "9223372036854775808",
            "\u{fffd}",
        ] {
            assert_eq!(parse_clock_offset_ms(Some(raw)), 0, "raw = {raw:?}");
        }
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn clock_offset_apply_shifts_both_ways() {
        let now = TimestampMs::from_millis(10_000);
        assert_eq!(apply_clock_offset(now, 0), now);
        assert_eq!(apply_clock_offset(now, 250).as_millis(), 10_250);
        assert_eq!(apply_clock_offset(now, -2000).as_millis(), 8000);
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn clock_offset_apply_saturates_at_zero_and_max() {
        assert_eq!(apply_clock_offset(TimestampMs::from_millis(1000), -2000).as_millis(), 0);
        assert_eq!(apply_clock_offset(TimestampMs::from_millis(0), i64::MIN).as_millis(), 0);
        assert_eq!(
            apply_clock_offset(TimestampMs::from_millis(u64::MAX - 1), 250).as_millis(),
            u64::MAX
        );
        assert_eq!(
            apply_clock_offset(TimestampMs::from_millis(u64::MAX), i64::MAX).as_millis(),
            u64::MAX
        );
    }
}
