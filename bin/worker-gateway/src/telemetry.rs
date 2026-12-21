//! Prometheus metric vocabulary for the worker gateway.
//!
//! Every name uses the `tn_worker_gateway_*` scope so that, under the shared
//! `tn-metrics` recorder, the gateway's series render beside the node's own
//! `tn_*` metrics and one Prometheus/Grafana setup covers both. Instrumentation
//! is always compiled in; when the gateway runs without `--metrics` no recorder
//! is installed and every macro below is a cheap no-op against the global noop
//! recorder.
//!
//! Four recorders partition every proxied request:
//!
//! - [`record_forwarded`] bumps `tn_worker_gateway_requests_total{outcome="forwarded"}` for a
//!   request handed to an upstream (a worker, or the `--redirect-queries` endpoint) whose answer is
//!   relayed;
//! - [`record_rejection`] bumps `tn_worker_gateway_requests_total{outcome="rejected"}` plus
//!   `tn_worker_gateway_rejections_total{reason=...}` for a request the gateway answered with a
//!   JSON-RPC error, a submission whose answer was lost after the worker's `2xx` included;
//! - [`record_upstream_error`] bumps `tn_worker_gateway_requests_total{outcome="upstream_error"}`
//!   plus `tn_worker_gateway_rejections_total{reason="upstream_error"}` for a request whose
//!   upstream's answer carried no JSON-RPC body to pass on (an error status without a JSON body, an
//!   answer from the `--redirect-queries` endpoint without one, or a `1xx`, `204`, `205` or `304`),
//!   which the gateway replaced with a JSON-RPC error;
//! - [`record_cancelled`] bumps `tn_worker_gateway_requests_total{outcome="cancelled"}` for a
//!   request whose connection closed before the gateway answered it (a client disconnect, the
//!   connection-lifetime cap or shutdown dropped it mid-flight).
//!
//! Their sum is the total proxied-request count, a cancelled request included,
//! and `rejections_total` breaks the non-forwarded side down by reason. The gateway's own `/health`
//! and `/ready` probes are not proxied and are deliberately not counted, so the in-flight
//! gauge and request counters reflect real client load only.
//! A probe path requested with a method other than `GET` or `HEAD` is counted,
//! though: its `405` is a `method_not_post` rejection, and on the client
//! listener a `429` before it a `rate_limited` one.
//!
//! [`Throttle`] rate-limits a log call site (one hit per request, or per
//! connection for the accept loops), so request volume cannot drive log volume;
//! the counters above still count every request.
//!
//! [`record_routed`] counts every forward attempt that resolves, by route and
//! result (an attempt the request deadline or a client disconnect drops before
//! its response head records none: it shows as
//! `rejections_total{reason="request_timeout"}` or as
//! `requests_total{outcome="cancelled"}`), which splits the load between the
//! worker and the query upstream (a forwarded answer whose body then fails is
//! counted again, as `body_failed`: a relayed body that fails mid-stream, or a
//! worker's answer to a submission that is lost while it is read whole), and
//! [`record_mixed_batch`] counts the batches sent to the query upstream only
//! because they mixed submissions with other calls.
//!
//! [`InFlightSlot`] pairs a held in-flight permit with the gauge that counts
//! it, so `tn_worker_gateway_route_inflight{route}` always equals the permits
//! held on that route's cap, and `tn_worker_gateway_upstream_inflight` the
//! permits held on the cap of concurrent requests to the worker.
//! [`RequestBytesHeld`] keeps a gauge of the request-body bytes held against
//! the in-flight byte budget (`--max-inflight-request-bytes`).
//!
//! [`record_dns_lookup`] counts the outcomes of name resolution by the upstream
//! clients' caching resolvers, both clients in one series (see [`crate::dns`]).
//!
//! [`record_connection_refused`] counts inbound connections the accept loop
//! closed without serving, by `reason`. They never carry a request to the
//! proxy, so they appear in neither request counter.
//!
//! [`record_accept_error`] counts failed `accept()` calls on either listener,
//! by `listener` and `kind`; its warnings are throttled, the counter is not.
//!
//! [`record_rate_limit_overflow`] counts the charges the rate limiter meters on
//! the one overflow bucket shared by the clients a full per-IP table cannot
//! track (see [`crate::ratelimit`]).
//!
//! [`ConnectionSlot`] pairs an accepted client connection's
//! `--max-connections` permit with `tn_worker_gateway_open_connections`, so the
//! gauge always equals the slots held; at the cap, new connections wait in the
//! kernel's accept backlog.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::{Duration, Instant},
};

use metrics::{counter, gauge, histogram, Gauge};
use tn_primitives::{Noticer, TaskError};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use url::Url;

use crate::proxy::UpstreamOrigin;

/// Concurrent in-flight proxied requests, a relayed response counting until
/// its body has finished streaming. This is the intended
/// horizontal-autoscaling signal: unlike CPU it tracks queueing and latency
/// pressure directly, so it still climbs while a slow upstream leaves the
/// gateway's own CPU idle.
const INFLIGHT_REQUESTS: &str = "tn_worker_gateway_inflight_requests";

/// Proxied requests by terminal `outcome` (`forwarded`, `rejected`,
/// `upstream_error` or `cancelled`).
const REQUESTS_TOTAL: &str = "tn_worker_gateway_requests_total";

/// Rejected and upstream-error proxied requests by `reason` (the
/// `GatewayError` reason label). Of the two alike, `method_not_allowed` is the
/// `403` method policy and `method_not_post` HTTP's `405`.
const REJECTIONS_TOTAL: &str = "tn_worker_gateway_rejections_total";

/// End-to-end proxied-request duration, in seconds, until the response body has
/// finished streaming. The `_seconds` suffix picks up the recorder's latency
/// histogram buckets.
const REQUEST_DURATION_SECONDS: &str = "tn_worker_gateway_request_duration_seconds";

/// Per-worker upstream readiness as last seen by the poller (`1` ready, `0`
/// not-ready), labelled by `worker_id` and `upstream` (the RPC URL's origin),
/// so two nodes whose workers share an id keep separate series.
const UPSTREAM_READY: &str = "tn_worker_gateway_upstream_ready";

/// Forward attempts that resolved, by `route` (`worker` or `query`) and
/// `result` (`forwarded`, `upstream_error`, `unreachable` or `timeout`), plus
/// `body_failed` for a forwarded response whose body then failed mid-stream, or
/// a worker's answer to a submission lost while it was read whole. An attempt
/// the request deadline or a client disconnect drops before its head has no
/// result here.
const ROUTED_REQUESTS_TOTAL: &str = "tn_worker_gateway_routed_requests_total";

/// Batches sent whole to the query upstream because they mixed submissions
/// with other calls.
const MIXED_BATCHES_TOTAL: &str = "tn_worker_gateway_mixed_batches_total";

/// Requests holding a slot on their class's in-flight cap, by `route`
/// (`submission` or `query`).
const ROUTE_INFLIGHT: &str = "tn_worker_gateway_route_inflight";

/// Requests this gateway is forwarding to a worker right now, under
/// `--max-upstream-inflight`.
const UPSTREAM_INFLIGHT: &str = "tn_worker_gateway_upstream_inflight";

/// Request-body bytes currently held against the in-flight byte budget
/// (`--max-inflight-request-bytes`): what admitted requests reserved before
/// their bodies were read, until they are forwarded or rejected.
const INFLIGHT_REQUEST_BYTES: &str = "tn_worker_gateway_inflight_request_bytes";

/// Name resolutions by the upstream clients' caching resolvers, by `result`:
/// `hit` (answered from the cache, fresh or stale), `miss` (a lookup was
/// started), `error` (a started lookup failed) or `rejected` (a lookup was
/// needed but every lookup slot was busy). A resolve that joins a lookup
/// already in flight for the same host is counted only by that lookup's
/// `miss`; a stale hit whose background refresh could not start counts as
/// both `hit` and `rejected`.
const DNS_LOOKUPS_TOTAL: &str = "tn_worker_gateway_dns_lookups_total";

/// Inbound connections closed at accept without being served, by `reason`
/// (`per_ip_cap`: the client's prefix already held `--max-connections-per-ip`
/// connections; `proxy_header`: a `--proxy-protocol` peer's PROXY header was
/// missing, malformed or late; `proxy_header_cap`: half of `--max-connections`
/// connections from such peers, counted across all of them, were already
/// waiting for their PROXY headers).
const CONNECTIONS_REFUSED_TOTAL: &str = "tn_worker_gateway_connections_refused_total";

/// Client-listener connections holding a `--max-connections` slot. While it
/// reads the cap, new connections wait in the kernel's accept backlog. The
/// `--probe-addr` listener has no cap and is not counted.
const OPEN_CONNECTIONS: &str = "tn_worker_gateway_open_connections";

/// Sampled access-log lines the line ceiling
/// (`--access-log-max-lines-per-second`) dropped.
const ACCESS_LOG_SUPPRESSED_TOTAL: &str = "tn_worker_gateway_access_log_suppressed_total";

/// Failed `accept()` calls, by `listener` (`client`: `--listen-addr`;
/// `probe`: `--probe-addr`) and `kind` (`connection`: an error about the one
/// connection being accepted, retried at once; `resource`: one about the
/// process, such as fd exhaustion, which the accept loop backs off from). A
/// failed accept holds no connection, so no connection series counts it.
const ACCEPT_ERRORS_TOTAL: &str = "tn_worker_gateway_accept_errors_total";

/// Charges the rate limiter metered on its per-IP overflow bucket (a request's
/// first call at the edge, or a batch's calls beyond the first) because the
/// full per-IP table could not track their client, whether that bucket admitted
/// them or not. A non-zero rate means those clients are sharing one client's
/// budget until a sweep frees idle entries.
const RATE_LIMIT_OVERFLOW_TOTAL: &str = "tn_worker_gateway_rate_limit_overflow_total";

/// How long a [`Throttle`] stays quiet after it lets a line through.
const THROTTLE_WINDOW: Duration = Duration::from_secs(10);

/// RAII guard covering one proxied request.
///
/// Entering bumps the in-flight gauge and starts the duration timer; dropping
/// releases the gauge and records the elapsed duration. The handler holds the
/// guard by value and, for a relayed response, hands it to the response body,
/// so the gauge and the duration cover the body streaming to the client too.
/// Every exit path is covered by one decrement, including a mid-flight cancel
/// when the request-timeout layer aborts the handler future (the guard is
/// dropped as the future unwinds) and a body dropped before its end.
pub(crate) struct RequestInFlight {
    /// When the request entered the proxy handler.
    start: Instant,
}

impl RequestInFlight {
    /// Enter the proxy handler: increment the in-flight gauge and start timing.
    pub(crate) fn enter() -> Self {
        gauge!(INFLIGHT_REQUESTS).increment(1.0);
        Self { start: Instant::now() }
    }
}

impl Drop for RequestInFlight {
    fn drop(&mut self) {
        gauge!(INFLIGHT_REQUESTS).decrement(1.0);
        histogram!(REQUEST_DURATION_SECONDS).record(self.start.elapsed().as_secs_f64());
    }
}

/// RAII guard for one held in-flight slot: the semaphore permit plus the gauge
/// that counts it.
///
/// The gauge is raised only once the permit is held and lowered when the guard
/// drops, which also returns the permit, so the gauge cannot drift from the
/// permits actually held. A request refused for want of a slot never touches
/// the gauge.
pub(crate) struct InFlightSlot {
    /// The held permit; dropping it frees the slot.
    _permit: OwnedSemaphorePermit,
    /// The gauge counting this slot.
    gauge: Gauge,
}

impl InFlightSlot {
    /// Take a slot on the in-flight cap of route class `route` (`submission`
    /// or `query`) without waiting, or `None` when every slot is taken.
    pub(crate) fn route(slots: &Arc<Semaphore>, route: &'static str) -> Option<Self> {
        Self::try_acquire(slots, || gauge!(ROUTE_INFLIGHT, "route" => route))
    }

    /// Take a slot on the cap of concurrent requests to the worker without
    /// waiting, or `None` when every slot is taken.
    pub(crate) fn upstream(slots: &Arc<Semaphore>) -> Option<Self> {
        Self::try_acquire(slots, || gauge!(UPSTREAM_INFLIGHT))
    }

    /// Take a permit from `slots` without waiting and raise the gauge `gauge`
    /// builds, or `None` (gauge untouched) when no permit is free.
    fn try_acquire(slots: &Arc<Semaphore>, gauge: impl FnOnce() -> Gauge) -> Option<Self> {
        let permit = Arc::clone(slots).try_acquire_owned().ok()?;
        let gauge = gauge();
        gauge.increment(1.0);
        Some(Self { _permit: permit, gauge })
    }
}

impl Drop for InFlightSlot {
    fn drop(&mut self) {
        self.gauge.decrement(1.0);
    }
}

/// RAII guard for one accepted client connection's `--max-connections` slot:
/// the semaphore permit plus the open-connections gauge that counts it.
///
/// The accept loop builds it only once a connection is accepted, so a failed
/// accept never counts, and the connection's task drops it when the
/// connection ends, lowering the gauge as the permit goes back, so the gauge
/// cannot drift from the slots actually held.
pub(crate) struct ConnectionSlot {
    /// The held permit; dropping it frees the slot.
    _permit: OwnedSemaphorePermit,
}

impl ConnectionSlot {
    /// Count the connection accepted under `permit` as open.
    pub(crate) fn open(permit: OwnedSemaphorePermit) -> Self {
        gauge!(OPEN_CONNECTIONS).increment(1.0);
        Self { _permit: permit }
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        gauge!(OPEN_CONNECTIONS).decrement(1.0);
    }
}

/// RAII guard covering the bytes one request holds against the in-flight byte
/// budget.
///
/// Entering raises the held-bytes gauge by the reservation; dropping lowers it
/// by the same amount, so every exit path (forwarded, rejected, timed out, or
/// cancelled by a client disconnect) is covered by one decrement.
#[derive(Debug)]
pub(crate) struct RequestBytesHeld {
    /// The reservation this guard accounts for, in bytes.
    bytes: u32,
}

impl RequestBytesHeld {
    /// Account for `bytes` newly held against the budget.
    pub(crate) fn enter(bytes: u32) -> Self {
        gauge!(INFLIGHT_REQUEST_BYTES).increment(f64::from(bytes));
        Self { bytes }
    }
}

impl Drop for RequestBytesHeld {
    fn drop(&mut self) {
        gauge!(INFLIGHT_REQUEST_BYTES).decrement(f64::from(self.bytes));
    }
}

/// Record a request forwarded to an upstream (a terminal success).
pub(crate) fn record_forwarded() {
    counter!(REQUESTS_TOTAL, "outcome" => "forwarded").increment(1);
}

/// Record a request the gateway answered with a JSON-RPC error, keyed by a
/// stable machine-readable `reason`.
pub(crate) fn record_rejection(reason: &'static str) {
    counter!(REQUESTS_TOTAL, "outcome" => "rejected").increment(1);
    counter!(REJECTIONS_TOTAL, "reason" => reason).increment(1);
}

/// Record a request whose upstream's answer carried no JSON-RPC body to pass
/// on (an error status without a JSON body, an answer from the query upstream
/// without one, or a `1xx`, `204`, `205` or `304`), which the gateway replaced with a
/// JSON-RPC error. It is kept apart from [`record_rejection`]'s `rejected`
/// outcome because the gateway did forward it and the upstream answered.
pub(crate) fn record_upstream_error(reason: &'static str) {
    counter!(REQUESTS_TOTAL, "outcome" => "upstream_error").increment(1);
    counter!(REJECTIONS_TOTAL, "reason" => reason).increment(1);
}

/// Record a request dropped before the gateway answered it: its connection
/// closed (a client disconnect, the connection-lifetime cap or shutdown)
/// while the request was in flight, so no other outcome was recorded.
pub(crate) fn record_cancelled() {
    counter!(REQUESTS_TOTAL, "outcome" => "cancelled").increment(1);
}

/// Record one resolved forward attempt on `route` (`worker` or `query`) with
/// its `result` (`forwarded`, `upstream_error`, `unreachable` or `timeout`),
/// or, after its `forwarded`, an answer whose body then failed (`body_failed`).
pub(crate) fn record_routed(route: &'static str, result: &'static str) {
    counter!(ROUTED_REQUESTS_TOTAL, "route" => route, "result" => result).increment(1);
}

/// Record a batch sent whole to the query upstream because it mixed
/// submissions with other calls.
pub(crate) fn record_mixed_batch() {
    counter!(MIXED_BATCHES_TOTAL).increment(1);
}

/// Record an inbound connection closed at accept without being served, keyed
/// by a stable machine-readable `reason`.
pub(crate) fn record_connection_refused(reason: &'static str) {
    counter!(CONNECTIONS_REFUSED_TOTAL, "reason" => reason).increment(1);
}

/// Record a sampled access-log line dropped because the second's line ceiling
/// was already reached.
pub(crate) fn record_access_log_suppressed() {
    counter!(ACCESS_LOG_SUPPRESSED_TOTAL).increment(1);
}

/// Record a failed `accept()` on `listener` (`client` or `probe`), of
/// `kind` `connection` or `resource`.
pub(crate) fn record_accept_error(listener: &'static str, kind: &'static str) {
    counter!(ACCEPT_ERRORS_TOTAL, "listener" => listener, "kind" => kind).increment(1);
}

/// Record a charge metered on the per-IP overflow bucket, admitted or not,
/// because the full per-IP table could not track its client.
pub(crate) fn record_rate_limit_overflow() {
    counter!(RATE_LIMIT_OVERFLOW_TOTAL).increment(1);
}

/// Record one name resolution with its `result` (`hit`, `miss`, `error` or
/// `rejected`).
pub(crate) fn record_dns_lookup(result: &'static str) {
    counter!(DNS_LOOKUPS_TOTAL, "result" => result).increment(1);
}

/// Publish a worker's current readiness as a `0`/`1` gauge, keyed by its
/// worker id and the origin of its `rpc_url`.
pub(crate) fn set_upstream_ready(worker_id: u16, rpc_url: &Url, ready: bool) {
    gauge!(
        UPSTREAM_READY,
        "worker_id" => worker_id.to_string(),
        "upstream" => UpstreamOrigin(rpc_url).to_string()
    )
    .set(if ready { 1.0 } else { 0.0 });
}

/// Rate limit for one log call site (hit per request or per connection).
///
/// A rejection a client can trigger at will (a loop marker, a junk
/// transaction) or a failing upstream would otherwise write one warning per
/// request, so request volume would drive log volume. The first event is
/// logged; every later event within [`THROTTLE_WINDOW`] of the last logged
/// line is only counted, and the first event after the window is logged again
/// carrying that count. When no event follows, [`run_throttle_summaries`]
/// writes the count on a summary line naming the call site once the window
/// has passed. A call site therefore writes at most one line per window,
/// either its own or a summary. The metrics still count every event.
#[derive(Debug)]
pub(crate) struct Throttle {
    /// The call site, named on the summary line a flush writes.
    site: &'static str,
    /// When the call site last logged, and what it has suppressed since.
    state: Mutex<ThrottleState>,
}

impl Throttle {
    /// A throttle that lets its first event through; `const` so a call site
    /// can keep its own in a `static`.
    pub(crate) const fn new(site: &'static str) -> Self {
        Self { site, state: Mutex::new(ThrottleState { last_logged: None, suppressed: 0 }) }
    }

    /// Whether to log an event now: `Some` with the number of events
    /// suppressed since the last logged line, or `None` to suppress it.
    pub(crate) fn admit(&self) -> Option<u64> {
        self.admit_at(Instant::now())
    }

    /// [`Self::admit`] for an event at `now`.
    fn admit_at(&self, now: Instant) -> Option<u64> {
        // a poisoned lock only means a panic while holding it; the two plain
        // fields are still consistent enough to throttle a log line
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match state.last_logged {
            Some(last) if now.saturating_duration_since(last) < THROTTLE_WINDOW => {
                state.suppressed = state.suppressed.saturating_add(1);
                None
            }
            _ => {
                state.last_logged = Some(now);
                Some(std::mem::take(&mut state.suppressed))
            }
        }
    }

    /// The count a summary line should report at `now` with no new event:
    /// `Some` once events were suppressed and a whole window has passed since
    /// the last line. The summary is itself the call site's line for the next
    /// window.
    fn flush_at(&self, now: Instant) -> Option<u64> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match state.last_logged {
            Some(last)
                if state.suppressed > 0
                    && now.saturating_duration_since(last) >= THROTTLE_WINDOW =>
            {
                state.last_logged = Some(now);
                Some(std::mem::take(&mut state.suppressed))
            }
            _ => None,
        }
    }
}

/// Every [`THROTTLE_WINDOW`] until `shutdown` fires, write one summary line
/// for each throttle whose suppressed count has waited a whole window, and at
/// shutdown one last line for every throttle with a pending count.
///
/// Without it, a burst that stops inside its window would go unreported until
/// the call site's next event, however late that comes. A burst is therefore
/// summarized at most two windows after its first line, or at shutdown if that
/// comes first.
pub(crate) async fn run_throttle_summaries(
    throttles: &'static [&'static Throttle],
    shutdown: Noticer,
) -> Result<(), TaskError> {
    let mut ticker = tokio::time::interval(THROTTLE_WINDOW);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // consume the immediate first tick: nothing can be due at startup
    ticker.tick().await;
    // set on shutdown: one last pass then writes every pending count, due or
    // not, so a burst in the last windows is not dropped
    let mut stopping = false;
    loop {
        tokio::select! {
            () = &shutdown, if !stopping => {
                stopping = true;
                ticker.reset_immediately();
            }
            _ = ticker.tick() => {
                // a whole window ahead at shutdown, so every pending count is due
                let now = if stopping { Instant::now() + THROTTLE_WINDOW } else { Instant::now() };
                throttles.iter().for_each(|throttle| {
                    if let Some(suppressed) = throttle.flush_at(now) {
                        tracing::warn!(
                            target: "gateway::proxy",
                            site = throttle.site,
                            suppressed,
                            "warnings suppressed since the last line"
                        );
                    }
                });
                if stopping {
                    break;
                }
            }
        }
    }
    Ok(())
}

/// The state behind a [`Throttle`].
#[derive(Debug)]
struct ThrottleState {
    /// When the last line was logged, `None` before the first event.
    last_logged: Option<Instant>,
    /// Events suppressed since the last logged line.
    suppressed: u64,
}

/// Test support: capture the metrics the code under test records.
#[cfg(test)]
pub(crate) mod test_utils {
    use std::collections::BTreeMap;

    use metrics::LocalRecorderGuard;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

    /// One series: its name and its sorted `(label, value)` pairs.
    type SeriesKey = (String, Vec<(String, String)>);

    /// Records every metric emitted on the current thread into a
    /// [`DebuggingRecorder`] for as long as it lives.
    ///
    /// The recorder is installed thread-locally, not globally, so tests stay
    /// independent. A `#[tokio::test]` runs on a current-thread runtime, so the
    /// gateway, mock upstreams and client spawned by a test all run on the test's
    /// thread and record here.
    ///
    /// A snapshot drains the recorder (counters and gauges reset to zero), so
    /// every read accumulates the new snapshot into running totals first. That
    /// makes a counter's total its whole count and an increment/decrement
    /// gauge's total its current value; a `set` gauge is only meaningful when it
    /// is read once after the code under test sets it.
    pub(crate) struct CapturedMetrics {
        /// Drains the recorder.
        snapshotter: Snapshotter,
        /// Keeps the recorder installed on this thread.
        _guard: LocalRecorderGuard<'static>,
        /// Every series seen so far, with its accumulated value.
        totals: BTreeMap<SeriesKey, f64>,
    }

    impl CapturedMetrics {
        /// Install a fresh recorder on the current thread.
        pub(crate) fn install() -> Self {
            // leaked so the thread-local guard can borrow it for the test's
            // lifetime; each test runs in its own process under nextest
            let recorder: &'static DebuggingRecorder =
                Box::leak(Box::new(DebuggingRecorder::new()));
            let snapshotter = recorder.snapshotter();
            let guard = metrics::set_default_local_recorder(recorder);
            Self { snapshotter, _guard: guard, totals: BTreeMap::new() }
        }

        /// Fold a fresh snapshot into the running totals.
        fn accumulate(&mut self) {
            for (key, _, _, value) in self.snapshotter.snapshot().into_vec() {
                let mut labels: Vec<_> = key
                    .key()
                    .labels()
                    .map(|label| (label.key().to_string(), label.value().to_string()))
                    .collect();
                labels.sort();
                let delta = match value {
                    // counts in a test stay far below 2^53, so the cast is exact
                    DebugValue::Counter(count) => count as f64,
                    DebugValue::Gauge(value) => value.into_inner(),
                    DebugValue::Histogram(values) => values.len() as f64,
                };
                *self.totals.entry((key.key().name().to_string(), labels)).or_default() += delta;
            }
        }

        /// The accumulated value of the series `name{labels}`, matching the
        /// label set exactly, or `0` if it was never recorded. A histogram reads
        /// as its number of samples.
        pub(crate) fn value(&mut self, name: &str, labels: &[(&str, &str)]) -> f64 {
            self.accumulate();
            let mut labels: Vec<_> = labels
                .iter()
                .map(|(label, value)| ((*label).to_string(), (*value).to_string()))
                .collect();
            labels.sort();
            self.totals.get(&(name.to_string(), labels)).copied().unwrap_or_default()
        }

        /// Every recorded series of `name`, as sorted label sets with their
        /// accumulated values.
        pub(crate) fn series(&mut self, name: &str) -> Vec<(Vec<(String, String)>, f64)> {
            self.accumulate();
            self.totals
                .iter()
                .filter(|((series, _), _)| series == name)
                .map(|((_, labels), value)| (labels.clone(), *value))
                .collect()
        }
    }

    /// Whether this test has a process of its own (nextest's model), so a
    /// process-wide static it reads (an env var, a warning throttle) is
    /// touched by no other test.
    ///
    /// A test that needs this skips what depends on it when it is false (only
    /// its assertions on a throttled line, or the whole test when nothing else
    /// is left), with an `eprintln!` naming the reason: under `cargo test`
    /// every test shares one process, so a warning another test already
    /// admitted, or an env var another test reads, would make it fail by order.
    pub(crate) fn process_per_test() -> bool {
        std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics::{
        Counter, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    };
    use std::collections::BTreeMap;

    /// A counting recorder: it keeps the current value of every gauge, keyed
    /// by name and labels, and discards every other metric.
    #[derive(Clone, Default)]
    struct GaugeTally(Arc<Mutex<BTreeMap<String, f64>>>);

    impl GaugeTally {
        /// The current value of the gauge rendered as `key` (0 when unseen).
        fn value(&self, key: &str) -> f64 {
            self.0.lock().expect("tally lock").get(key).copied().unwrap_or_default()
        }

        /// Apply `update` to the gauge rendered as `key`.
        fn update(&self, key: &str, update: impl FnOnce(&mut f64)) {
            update(self.0.lock().expect("tally lock").entry(key.to_string()).or_default());
        }
    }

    /// One gauge's handle into a [`GaugeTally`].
    struct TalliedGauge {
        key: String,
        tally: GaugeTally,
    }

    impl GaugeFn for TalliedGauge {
        fn increment(&self, value: f64) {
            self.tally.update(&self.key, |gauge| *gauge += value);
        }

        fn decrement(&self, value: f64) {
            self.tally.update(&self.key, |gauge| *gauge -= value);
        }

        fn set(&self, value: f64) {
            self.tally.update(&self.key, |gauge| *gauge = value);
        }
    }

    impl Recorder for GaugeTally {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

        fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
            Counter::noop()
        }

        fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
            let key = key.labels().fold(key.name().to_string(), |rendered, label| {
                format!("{rendered}{{{}={}}}", label.key(), label.value())
            });
            Gauge::from_arc(Arc::new(TalliedGauge { key, tally: self.clone() }))
        }

        fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::noop()
        }
    }

    const QUERY: &str = "tn_worker_gateway_route_inflight{route=query}";
    const SUBMISSION: &str = "tn_worker_gateway_route_inflight{route=submission}";

    #[test]
    fn route_inflight_gauges_follow_held_permits() {
        let tally = GaugeTally::default();
        metrics::with_local_recorder(&tally, || {
            let query_slots = Arc::new(Semaphore::new(2));
            let submission_slots = Arc::new(Semaphore::new(1));

            let first = InFlightSlot::route(&query_slots, "query").expect("first query slot");
            let second = InFlightSlot::route(&query_slots, "query").expect("second query slot");
            assert_eq!((tally.value(QUERY), query_slots.available_permits()), (2.0, 0));

            // a full cap refuses at once and leaves the gauge alone
            assert!(InFlightSlot::route(&query_slots, "query").is_none());
            assert_eq!(tally.value(QUERY), 2.0);

            // each class counts on its own label and its own permits
            let submission =
                InFlightSlot::route(&submission_slots, "submission").expect("submission slot");
            assert_eq!((tally.value(SUBMISSION), tally.value(QUERY)), (1.0, 2.0));

            // dropping a slot lowers the gauge and returns the permit together
            drop(first);
            assert_eq!((tally.value(QUERY), query_slots.available_permits()), (1.0, 1));
            drop(second);
            drop(submission);
            assert_eq!((tally.value(QUERY), tally.value(SUBMISSION)), (0.0, 0.0));
            assert_eq!(
                (query_slots.available_permits(), submission_slots.available_permits()),
                (2, 1)
            );
        });
    }

    /// `outcome="cancelled"` is part of the metrics contract like the
    /// rejection reasons, but it is no `GatewayError`, so
    /// `reason_labels_are_stable` cannot pin it; pin it here.
    #[test]
    fn record_cancelled_writes_outcome_cancelled() {
        let mut metrics = test_utils::CapturedMetrics::install();
        record_cancelled();
        assert_eq!(metrics.value(REQUESTS_TOTAL, &[("outcome", "cancelled")]), 1.0);
        assert_eq!(REQUESTS_TOTAL, "tn_worker_gateway_requests_total");
    }

    /// The overflow counter's name is part of the metrics contract; pin it.
    #[test]
    fn record_rate_limit_overflow_writes_the_counter() {
        let mut metrics = test_utils::CapturedMetrics::install();
        record_rate_limit_overflow();
        record_rate_limit_overflow();
        assert_eq!(metrics.value(RATE_LIMIT_OVERFLOW_TOTAL, &[]), 2.0);
        assert_eq!(RATE_LIMIT_OVERFLOW_TOTAL, "tn_worker_gateway_rate_limit_overflow_total");
    }

    #[test]
    fn warnings_are_throttled() {
        let throttle = Throttle::new("test");
        let start = Instant::now();
        // 1000 events within one second: only the first is logged
        let logged: Vec<_> = (0..1000)
            .filter_map(|ms| throttle.admit_at(start + Duration::from_millis(ms)))
            .collect();
        assert_eq!(logged, [0]);
        // nothing is summarized inside the window
        assert_eq!(throttle.flush_at(start + Duration::from_secs(9)), None);
        // once the window has passed the burst is summarized, with no further event
        assert_eq!(throttle.flush_at(start + THROTTLE_WINDOW), Some(999));
        // the summary opened a new window: an event inside it is counted, and the
        // next summary carries it
        assert_eq!(throttle.admit_at(start + THROTTLE_WINDOW + Duration::from_secs(1)), None);
        assert_eq!(throttle.flush_at(start + THROTTLE_WINDOW * 2), Some(1));
        // a quiet call site has nothing to summarize and logs its next event at once
        assert_eq!(throttle.flush_at(start + THROTTLE_WINDOW * 4), None);
        assert_eq!(throttle.admit_at(start + THROTTLE_WINDOW * 10), Some(0));
    }

    /// The accept-error counter's name and labels are part of the metrics
    /// contract; pin them.
    #[test]
    fn record_accept_error_writes_listener_and_kind() {
        let mut metrics = test_utils::CapturedMetrics::install();
        record_accept_error("probe", "resource");
        record_accept_error("client", "connection");
        record_accept_error("client", "connection");
        assert_eq!(
            metrics.value(ACCEPT_ERRORS_TOTAL, &[("listener", "probe"), ("kind", "resource")]),
            1.0
        );
        assert_eq!(
            metrics.value(ACCEPT_ERRORS_TOTAL, &[("listener", "client"), ("kind", "connection")]),
            2.0
        );
        assert_eq!(
            metrics.value(ACCEPT_ERRORS_TOTAL, &[("listener", "client"), ("kind", "resource")]),
            0.0
        );
        assert_eq!(ACCEPT_ERRORS_TOTAL, "tn_worker_gateway_accept_errors_total");
    }

    /// In-memory log sink for a scoped fmt subscriber.
    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl CapturedLogs {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap_or_else(PoisonError::into_inner))
                .into_owned()
        }
    }

    impl std::io::Write for CapturedLogs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap_or_else(PoisonError::into_inner).extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A count still pending when shutdown fires is written on a last summary
    /// line, however little of its window has passed, and the task then ends.
    #[tokio::test]
    async fn throttle_summaries_flush_pending_counts_on_shutdown() {
        static THROTTLE: Throttle = Throttle::new("shutdown_flush_test");
        static THROTTLES: [&Throttle; 1] = [&THROTTLE];
        // the test runs on a current-thread runtime, so a thread-local default
        // subscriber sees the summary task's line
        let captured = CapturedLogs::default();
        let writer = captured.clone();
        let subscriber =
            tracing_subscriber::fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        // the first event is logged, the second only counted
        assert_eq!(THROTTLE.admit(), Some(0));
        assert_eq!(THROTTLE.admit(), None);
        let shutdown = tn_primitives::Notifier::new();
        let noticer = shutdown.subscribe();
        shutdown.notify();
        tokio::time::timeout(Duration::from_secs(1), run_throttle_summaries(&THROTTLES, noticer))
            .await
            .expect("ends at once on shutdown")
            .expect("ok");
        // the shutdown pass took the pending count, so nothing is left to summarize
        assert_eq!(THROTTLE.flush_at(Instant::now() + THROTTLE_WINDOW * 2), None);
        // and wrote it on exactly one summary line naming the site
        let logs = captured.text();
        let lines: Vec<&str> =
            logs.lines().filter(|line| line.contains("shutdown_flush_test")).collect();
        let [line] = lines.as_slice() else {
            panic!("exactly one line must name the site:\n{logs}");
        };
        assert!(line.contains(" WARN "), "{line}");
        assert!(line.contains("site=\"shutdown_flush_test\""), "{line}");
        assert!(line.contains("suppressed=1"), "{line}");
        assert!(line.contains("warnings suppressed since the last line"), "{line}");
    }
}
