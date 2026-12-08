//! The HTTP side of `--forward-txs`: one JSON-RPC client per target, tried in configured order.
//!
//! [`TxForwarder::submit`] sends the client's bytes as `eth_sendRawTransaction` to the first
//! target that is not demoted, then down the list. A JSON-RPC error reply to the request is the
//! validator's verdict and ends the walk: the client receives the error object unchanged. The
//! one exception is [`POOL_FULL_CODE`] (`-32003`, "txpool is full"), which describes the
//! target's pool rather than the transaction: the walk moves to the next target without
//! demoting this one, and the client receives the last such answer only when no target accepts.
//! A request too large to send (refused by the client's own size cap, or answered with HTTP 413)
//! also ends the walk, with the oversized-request error: the bytes are at fault, not the target,
//! and failing over would upload them to every target in turn. Anything else short of a reply (a
//! refused or reset connection, a timeout, another non-2xx status, an oversized or malformed
//! body, a result or an error that carries another request's id) demotes the target for
//! [`DEMOTION_COOLDOWN`] and moves to the next one.
//!
//! Demoted targets are still tried, after every healthy one, so a list whose targets are all
//! demoted keeps serving. When a target's cooldown runs out, one submission probes it in its
//! configured place while the others keep trying it last, so a target that still hangs costs one
//! attempt timeout per cooldown rather than one per submission. When every target fails or
//! [`SUBMIT_BUDGET`] runs out, the client receives one fixed error that names no target and
//! carries no data. An attempt the budget cut short of the attempt timeout is not charged to its
//! target.
//!
//! A target's URL is private operator configuration, so this module never logs it: log lines and
//! metric labels name a target by its index in the list. The HTTP connector underneath
//! (hyper-util) logs each new connection's resolved `ip:port` at debug, which the default
//! `--log.file.filter debug` writes to the node's log file, and stdout carries it too when it
//! runs at debug. Adding `hyper_util::client::legacy::connect=info` to `--log.file.filter` and
//! `--log.stdout.filter` keeps it out. Keeping the address out of logs is hygiene; the
//! validator's firewall is what protects the target.
//!
//! All work runs inside the request future and no task is spawned. Clients connect lazily, so
//! building a forwarder dials nothing.

use std::{
    fmt,
    future::Future,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};

use alloy::transports::Authorization;
use jsonrpsee::{
    core::{
        client::{
            ClientT as _, Error as ClientError, MiddlewareBatchResponse, MiddlewareMethodResponse,
            MiddlewareNotifResponse,
        },
        middleware::{
            layer::RpcLogger, Batch, Notification, Request, RpcServiceBuilder, RpcServiceT,
        },
    },
    http_client::{
        transport::{Error as TransportError, HttpBackend},
        HeaderMap, HeaderValue, HttpClient, HttpClientBuilder, RpcService,
    },
    rpc_params,
    types::{
        error::{INTERNAL_ERROR_CODE, OVERSIZED_REQUEST_CODE, OVERSIZED_REQUEST_MSG},
        ErrorObject, ErrorObjectOwned, InvalidRequestId,
    },
};
use tn_types::{Bytes, B256};
use tokio::time::Instant;
use tracing::{debug, warn};

use super::{
    target::{ForwardTarget, ForwardTargets},
    SanitizeRules,
};
use crate::metrics::{RpcTxForwardFailure, RpcTxForwardMetrics, RpcTxForwardOutcome};

/// The longest one target gets to answer one submission, including the wait for a connection
/// slot. Matches the node-record forwarder's per-send timeout.
pub(crate) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest one submission spends across every target before the client gets the fixed
/// unavailable error. Matches the node-record forwarder's per-transaction budget.
pub(crate) const SUBMIT_BUDGET: Duration = Duration::from_secs(15);

/// How long a target that failed below the JSON-RPC layer is tried only after the healthy ones.
pub(crate) const DEMOTION_COOLDOWN: Duration = Duration::from_secs(30);

/// The largest response body read from a target. An `eth_sendRawTransaction` reply is a hash or
/// an error object, so anything near this is not a reply.
pub(crate) const MAX_RESPONSE_BYTES: u32 = 64 * 1024;

/// Added to the node's own request size limit for the forwarded request. The client rebuilds the
/// JSON-RPC envelope with its own request id and the `0x` prefix an incoming request may omit, so
/// a submission the node accepted at its limit grows by a few bytes on the way out.
const REQUEST_SIZE_HEADROOM: u32 = 1024;

/// The most requests in flight to one target. Further submissions wait for a slot inside their
/// attempt timeout, which bounds the load one public node can put on its validator.
pub(crate) const MAX_INFLIGHT_PER_TARGET: usize = 128;

/// The JSON-RPC code reth answers a full pool with (`RpcPoolError::TxPoolOverflow`, "txpool is
/// full"). Another target's pool may have room, so this answer moves the submission to the next
/// target instead of ending it.
///
/// Reth also uses this code as its catch-all for invalid-transaction variants with no code of
/// their own (insufficient funds, for example). Every target repeats such a verdict, so failing
/// over on it costs one attempt per target and the client still receives the same error.
pub(crate) const POOL_FULL_CODE: i32 = -32003;

/// The least time between two "all targets failed" warnings.
const UNAVAILABLE_WARN_INTERVAL: Duration = Duration::from_secs(30);

/// The message of the one error a client sees when no target answered.
pub(crate) const UNAVAILABLE_MESSAGE: &str = "transaction submission unavailable";

/// Marks a timestamp slot that has never been written.
const NEVER: u64 = u64::MAX;

/// The longest request or reply jsonrpsee's request logger prints, its default.
const RPC_LOG_MAX_LEN: u32 = 1024;

/// Relays raw transactions to the ordered `--forward-txs` targets with failover and demotion.
///
/// One instance per process, shared by every worker's RPC server through an `Arc`, so all
/// lanes share the connection pools, the demotion state and the metrics.
pub(crate) struct TxForwarder {
    /// The targets in configured (failover) order.
    targets: Vec<Target>,
    /// The `--sanitize-txs` checks, or `None` when the precheck is the fee cap alone.
    sanitize: Option<SanitizeRules>,
    /// The attempt timeout, submit budget and demotion cooldown.
    timeouts: Timeouts,
    /// The zero point of the millisecond clock behind the demotion and warning timestamps.
    started: Instant,
    /// When the last "all targets failed" warning was logged, in ms since `started`.
    last_unavailable_warn_ms: AtomicU64,
    /// Whether the "set on a committee member" warning has been logged.
    committee_warned: AtomicBool,
    /// `--forward-txs-mirror`: whether each worker's submission handler copies an accepted
    /// transaction into its own pool.
    mirror: bool,
}

impl TxForwarder {
    /// Build one lazily connecting HTTP client per target.
    ///
    /// `sanitize` carries the `--sanitize-txs` checks the submission handler runs before
    /// forwarding. `max_request_bytes` is the node's own `--rpc.max-request-size`; the client
    /// allows [`REQUEST_SIZE_HEADROOM`] more, since the forwarded envelope can be a few bytes
    /// larger than the request this node accepted. Building an `https://` client installs rustls's
    /// `ring` crypto provider as the process default when none is installed yet (jsonrpsee does
    /// this to pick one of the two providers the build enables).
    ///
    /// A target's `user:password` goes out as a basic-auth header built from the percent-decoded
    /// credentials, and the client dials the URL without its userinfo. jsonrpsee would otherwise
    /// encode the userinfo exactly as the URL spells it, so `p%40ss` would reach the target
    /// instead of `p@ss`.
    pub(crate) fn new(
        targets: &ForwardTargets,
        sanitize: Option<SanitizeRules>,
        max_request_bytes: u32,
    ) -> eyre::Result<Self> {
        let targets = targets
            .as_slice()
            .iter()
            .enumerate()
            .map(|(index, target)| {
                target_client(target, max_request_bytes)
                    .map(|client| Target { client, demoted_until_ms: AtomicU64::new(0) })
                    .map_err(|e| {
                        eyre::eyre!("failed to build the client for forward target {index}: {e}")
                    })
            })
            .collect::<eyre::Result<Vec<_>>>()?;
        RpcTxForwardMetrics::init(targets.len());
        Ok(Self {
            targets,
            sanitize,
            timeouts: Timeouts::default(),
            started: Instant::now(),
            last_unavailable_warn_ms: AtomicU64::new(NEVER),
            committee_warned: AtomicBool::new(false),
            mirror: false,
        })
    }

    /// The `--sanitize-txs` checks, or `None` when the precheck is the fee cap alone.
    pub(crate) const fn sanitize(&self) -> Option<SanitizeRules> {
        self.sanitize
    }

    /// Set `--forward-txs-mirror`. The relay itself never reads it: each worker's RPC server
    /// reads it once, when it builds its submission handler.
    pub(crate) const fn with_mirror(mut self, mirror: bool) -> Self {
        self.mirror = mirror;
        self
    }

    /// Whether `--forward-txs-mirror` is set.
    pub(crate) const fn mirror(&self) -> bool {
        self.mirror
    }

    /// Mark the committee-member warning as logged. `true` only for the first call, so the
    /// caller logs it once however many epochs find the node in a committee.
    pub(crate) fn claim_committee_warning(&self) -> bool {
        !self.committee_warned.swap(true, Ordering::Relaxed)
    }

    /// Replace the production timeouts so tests run in milliseconds.
    #[cfg(test)]
    pub(crate) fn with_timeouts(
        mut self,
        attempt: Duration,
        budget: Duration,
        cooldown: Duration,
    ) -> Self {
        self.timeouts = Timeouts { attempt, budget, cooldown };
        self
    }

    /// Forward one raw transaction and return the first target's verdict.
    ///
    /// `Ok` carries the hash a target returned. `Err` carries a target's JSON-RPC error object
    /// exactly as received, the oversized-request error when the request is too large to send,
    /// or the fixed unavailable error when no target answered within [`SUBMIT_BUDGET`]. A
    /// [`POOL_FULL_CODE`] answer is not a verdict: the next target is tried, and the client
    /// receives the last such answer if no later target gives a verdict.
    pub(crate) async fn submit(&self, bytes: &Bytes) -> Result<B256, ErrorObjectOwned> {
        let deadline = Instant::now() + self.timeouts.budget;
        // the last full-pool answer, returned instead of the unavailable error when no target
        // gives a verdict: a target did answer, and "txpool is full" tells the client to retry
        let mut pool_full = None;
        for index in self.attempt_order() {
            let Some(target) = self.targets.get(index) else { continue };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            // a timeout shorter than the attempt timeout says nothing about the target, so it
            // ends the submission without demoting or counting the target
            let budget_cut = remaining < self.timeouts.attempt;
            // the outer timeout also covers the wait for one of the target's request slots
            let attempt = tokio::time::timeout(
                remaining.min(self.timeouts.attempt),
                target.client.request::<B256, _>("eth_sendRawTransaction", rpc_params![bytes]),
            )
            .await;
            let kind = match attempt {
                Ok(Ok(hash)) => {
                    target.clear_demotion();
                    RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::Accepted);
                    return Ok(hash);
                }
                Ok(Err(ClientError::Call(error))) if error.code() == POOL_FULL_CODE => {
                    // the target answered, so it is healthy and keeps its place, but a full
                    // pool says nothing about the transaction: another target may have room
                    debug!(
                        target: "tn::rpc::forward",
                        target_index = index,
                        code = error.code(),
                        "target pool is full; trying the next target"
                    );
                    target.clear_demotion();
                    pool_full = Some(error);
                    continue;
                }
                Ok(Err(ClientError::Call(error))) => {
                    // the target answered this request (`ReplyIdCheck` matched the id): its
                    // verdict is final and the target is healthy
                    debug!(
                        target: "tn::rpc::forward",
                        target_index = index,
                        code = error.code(),
                        "target answered with an error"
                    );
                    target.clear_demotion();
                    RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::UpstreamError);
                    return Err(error);
                }
                Ok(Err(error)) if is_oversized_request(&error) => {
                    // the bytes are at fault, not the target: no demotion, no failover
                    debug!(
                        target: "tn::rpc::forward",
                        target_index = index,
                        %error,
                        "request too large to forward"
                    );
                    RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::UpstreamError);
                    return Err(oversized_request_error());
                }
                Ok(Err(error)) => {
                    let kind = failure_kind(&error);
                    debug!(
                        target: "tn::rpc::forward",
                        target_index = index,
                        kind = kind.label(),
                        %error,
                        "forward attempt failed"
                    );
                    kind
                }
                Err(_elapsed) if budget_cut => break,
                Err(_elapsed) => {
                    debug!(
                        target: "tn::rpc::forward",
                        target_index = index,
                        kind = RpcTxForwardFailure::Timeout.label(),
                        "forward attempt timed out"
                    );
                    RpcTxForwardFailure::Timeout
                }
            };
            target.demote_until(self.now_ms().saturating_add(millis(self.timeouts.cooldown)));
            RpcTxForwardMetrics::record_target_failure(index, kind);
        }
        if let Some(error) = pool_full {
            RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::UpstreamError);
            return Err(error);
        }
        RpcTxForwardMetrics::record_outcome(RpcTxForwardOutcome::Unavailable);
        self.warn_unavailable();
        Err(unavailable_error())
    }

    /// Target indices in attempt order: healthy targets in configured order, then demoted ones
    /// in configured order.
    ///
    /// The demotion state is read once, up front, so a target demoted during this submission is
    /// not tried a second time. A target whose cooldown has run out is tried in its configured
    /// place by the one submission that claims its probe ([`Target::is_demoted`]).
    fn attempt_order(&self) -> Vec<usize> {
        let now = self.now_ms();
        let probe = millis(self.timeouts.attempt);
        let mut order: Vec<(bool, usize)> = self
            .targets
            .iter()
            .enumerate()
            .map(|(index, target)| (target.is_demoted(now, probe), index))
            .collect();
        order.sort_unstable();
        order.into_iter().map(|(_, index)| index).collect()
    }

    /// Log that every target failed, at most once per [`UNAVAILABLE_WARN_INTERVAL`].
    fn warn_unavailable(&self) {
        let now = self.now_ms();
        let interval = millis(UNAVAILABLE_WARN_INTERVAL);
        let due = self
            .last_unavailable_warn_ms
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                (last == NEVER || now.saturating_sub(last) >= interval).then_some(now)
            })
            .is_ok();
        if due {
            warn!(
                target: "tn::rpc::forward",
                targets = self.targets.len(),
                "all --forward-txs targets failed; raw transaction submissions are being refused"
            );
        }
    }

    /// Milliseconds since this forwarder was built.
    fn now_ms(&self) -> u64 {
        millis(self.started.elapsed())
    }
}

impl fmt::Debug for TxForwarder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the clients' own Debug prints the target URL
        f.debug_struct("TxForwarder")
            .field("targets", &self.targets.len())
            .field("sanitize", &self.sanitize)
            .field("mirror", &self.mirror)
            .finish_non_exhaustive()
    }
}

/// One configured target and its demotion state.
struct Target {
    /// The lazily connecting JSON-RPC client for this target.
    client: TargetClient,
    /// The forwarder clock (ms) until which this target is tried after the healthy ones; 0 when
    /// healthy. A probe claim moves an expired deadline one attempt timeout ahead.
    demoted_until_ms: AtomicU64,
}

impl Target {
    /// Whether the target is demoted at `now_ms`.
    ///
    /// When the cooldown has run out, one caller claims the probe by moving the deadline
    /// `probe_ms` ahead and tries the target in its configured place; every other caller keeps
    /// trying it last until the probe clears or re-demotes it. A probe that is cancelled before
    /// it ends lapses after `probe_ms`, and the next caller probes again.
    fn is_demoted(&self, now_ms: u64, probe_ms: u64) -> bool {
        let until = self.demoted_until_ms.load(Ordering::Relaxed);
        if until == 0 {
            return false;
        }
        if until > now_ms {
            return true;
        }
        self.demoted_until_ms
            .compare_exchange(
                until,
                now_ms.saturating_add(probe_ms),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
    }

    /// Try this target after the healthy ones until `until_ms`.
    fn demote_until(&self, until_ms: u64) {
        self.demoted_until_ms.store(until_ms, Ordering::Relaxed);
    }

    /// Restore the target to its configured place in the order.
    fn clear_demotion(&self) {
        self.demoted_until_ms.store(0, Ordering::Relaxed);
    }
}

/// The forwarder's time bounds; production uses the module constants.
#[derive(Debug, Clone, Copy)]
struct Timeouts {
    /// Per-target attempt timeout.
    attempt: Duration,
    /// Whole-submission budget across targets.
    budget: Duration,
    /// Demotion cooldown after a failed attempt.
    cooldown: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self { attempt: ATTEMPT_TIMEOUT, budget: SUBMIT_BUDGET, cooldown: DEMOTION_COOLDOWN }
    }
}

/// The client each target gets: [`ReplyIdCheck`] over jsonrpsee's default request logger over the
/// HTTP transport.
type TargetClient = HttpClient<ReplyIdCheck<RpcLogger<RpcService<HttpBackend>>>>;

/// RPC middleware that refuses a reply whose id is not the request's.
///
/// The jsonrpsee client compares ids only for a result: it turns an error reply into
/// [`ClientError::Call`] before any id check. Without this layer, an error that carries another
/// request's id (a proxy that mixes up replies, a stale cached reply) would reach the client as
/// the target's verdict and stop the failover. A mismatch on either kind of reply becomes
/// [`ClientError::InvalidRequestId`], which [`failure_kind`] counts as malformed. A `null` id
/// matches no request, so an error the target could not tie to the request fails over too.
#[derive(Debug, Clone)]
struct ReplyIdCheck<S>(S);

impl<S> RpcServiceT for ReplyIdCheck<S>
where
    S: RpcServiceT<
            MethodResponse = Result<MiddlewareMethodResponse, ClientError>,
            BatchResponse = Result<MiddlewareBatchResponse, ClientError>,
            NotificationResponse = Result<MiddlewareNotifResponse, ClientError>,
        > + Send
        + Sync,
{
    type MethodResponse = S::MethodResponse;
    type BatchResponse = S::BatchResponse;
    type NotificationResponse = S::NotificationResponse;

    fn call<'a>(
        &self,
        request: Request<'a>,
    ) -> impl Future<Output = Self::MethodResponse> + Send + 'a {
        let id = request.id.clone();
        let reply = self.0.call(request);
        async move {
            let reply = reply.await?;
            if *reply.id() == id {
                Ok(reply)
            } else {
                Err(InvalidRequestId::NotPendingRequest(reply.id().to_string()).into())
            }
        }
    }

    // the forwarder sends neither batches nor notifications, so both pass through unchecked
    fn batch<'a>(
        &self,
        requests: Batch<'a>,
    ) -> impl Future<Output = Self::BatchResponse> + Send + 'a {
        self.0.batch(requests)
    }

    fn notification<'a>(
        &self,
        notification: Notification<'a>,
    ) -> impl Future<Output = Self::NotificationResponse> + Send + 'a {
        self.0.notification(notification)
    }
}

/// Build the lazily connecting client for one target. See [`TxForwarder::new`] for the limits
/// and the credentials.
fn target_client(target: &ForwardTarget, max_request_bytes: u32) -> eyre::Result<TargetClient> {
    let mut headers = HeaderMap::new();
    if let Some((user, password)) = target.credentials() {
        let mut value = HeaderValue::from_str(&Authorization::basic(user, password).to_string())?;
        // keeps the credentials out of the header's Debug output
        value.set_sensitive(true);
        headers.insert("authorization", value);
    }
    let client = HttpClientBuilder::default()
        .set_rpc_middleware(
            RpcServiceBuilder::new().layer_fn(ReplyIdCheck).rpc_logger(RPC_LOG_MAX_LEN),
        )
        .set_headers(headers)
        .request_timeout(ATTEMPT_TIMEOUT)
        .max_response_size(MAX_RESPONSE_BYTES)
        .max_request_size(max_request_bytes.saturating_add(REQUEST_SIZE_HEADROOM))
        .max_concurrent_requests(MAX_INFLIGHT_PER_TARGET)
        .build(target.endpoint())?;
    Ok(client)
}

/// Classify an attempt that ended without a JSON-RPC reply.
fn failure_kind(error: &ClientError) -> RpcTxForwardFailure {
    match error {
        ClientError::RequestTimeout => RpcTxForwardFailure::Timeout,
        // JSON that is not a JSON-RPC reply to the request: it does not parse as a response,
        // carries another request's id (a result or an error, see `ReplyIdCheck`), or its result
        // is not a hash
        ClientError::ParseError(_) | ClientError::InvalidRequestId(_) => {
            RpcTxForwardFailure::Malformed
        }
        // connection failures, non-2xx statuses, over-cap bodies and 2xx bodies that are empty or
        // not JSON all arrive as transport errors; the remaining variants do not occur on an HTTP
        // request but count the same
        _ => RpcTxForwardFailure::Transport,
    }
}

/// Whether `error` says the request was too large to send: refused by the client's own size cap
/// before any I/O, or answered with HTTP 413 by the target.
fn is_oversized_request(error: &ClientError) -> bool {
    match error {
        ClientError::Transport(error) => matches!(
            error.downcast_ref::<TransportError>(),
            Some(TransportError::RequestTooLarge | TransportError::Rejected { status_code: 413 })
        ),
        _ => false,
    }
}

/// The error a client sees when its request is too large to forward: the code and message the
/// node's own RPC server uses for a body over its limit (`-32007` "Request is too big"), without
/// the limit as data, which could describe a target's configuration.
pub(crate) fn oversized_request_error() -> ErrorObjectOwned {
    ErrorObject::owned(OVERSIZED_REQUEST_CODE, OVERSIZED_REQUEST_MSG, None::<()>)
}

/// The one error a client sees when no target answered: `-32603`, a fixed message, no data, so
/// it can carry neither a target nor timing detail.
pub(crate) fn unavailable_error() -> ErrorObjectOwned {
    ErrorObject::owned(INTERNAL_ERROR_CODE, UNAVAILABLE_MESSAGE, None::<()>)
}

/// A duration in whole milliseconds, saturating.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
