//! Simple TCP health/readiness endpoints for monitoring service availability.
//!
//! Implements a minimal HTTP/1.1 server with three routes on a single port:
//! - `GET /health/network` -> cached reachability for the primary and every configured worker
//!   swarm, returning `503` while not-ready and `200` when all swarms have established peers. This
//!   applies to validators, hubs and observers, and does not certify consensus or sync.
//! - any path except the readiness routes -> liveness: a fixed `200 OK` (the process is up),
//!   matching the original unconditional behavior.
//! - `GET /health/workers` -> readiness: a `200 OK` carrying a JSON envelope that reports, per
//!   worker, whether the worker is accepting transactions. The flag is also false while the node's
//!   mode refuses submissions (an inactive validator), matching RPC admission.
//!
//! The `/health/workers` readiness route is the contract a stateless worker gateway polls to
//! decide whether to forward RPC traffic to this node (see issue #712). The
//! endpoint always answers `200`; the JSON body is the machine-readable signal,
//! so the gateway (not the node) is responsible for translating "not accepting"
//! into a client-facing `503`.
//!
//! # Binding
//!
//! `--healthcheck 8080` binds `127.0.0.1:8080`; `--healthcheck [::1]:8080` or
//! `--healthcheck 10.0.0.5:8080` bind exactly that address; `--healthcheck 0.0.0.0:8080` is the
//! only way to listen on every interface (issue #1689). The bound endpoint and its reach are
//! reported at startup through `tn_metrics::report_listener_bound`.
//!
//! # Concurrency
//!
//! Connections are served concurrently, at most [`MAX_CONNECTIONS`] at a time (issue #1729). The
//! read, the readiness probe and the write each have a deadline, so an idle or slow client holds
//! its connection slot for a few seconds at most and cannot hold up a probe on another
//! connection. A connection beyond the limit waits in the listen backlog until a slot frees.

use std::{
    fmt,
    future::Future,
    net::{Ipv4Addr, SocketAddr},
    str::FromStr,
    time::Duration,
};

use crate::network_readiness::NetworkReadiness;
use futures::{stream::FuturesUnordered, Stream, StreamExt};
use serde::Serialize;
use tn_types::{TaskSpawner, WorkerId};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tracing::{debug, info};

/// Request path that serves the per-worker readiness envelope.
const WORKERS_PATH: &str = "/health/workers";

/// Request path that serves cached network reachability without querying a swarm.
const NETWORK_PATH: &str = "/health/network";

/// Version of the `/health/workers` payload envelope. Bump when the shape
/// changes so the gateway parser can stay forward-compatible.
const READINESS_VERSION: u32 = 1;

/// Bound on bytes read while parsing the request line. The HTTP request-target
/// always fits well within this, so a single read suffices to route.
const REQUEST_READ_BUF: usize = 1024;

/// Upper bound on waiting for a client's request before falling back to the
/// liveness response, and on writing the response, so a slow or idle client
/// releases its connection slot quickly.
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(2);

/// Upper bound on the readiness probe so a contended engine lock (e.g. held by
/// a writer during an epoch transition) cannot hold a connection slot. On
/// timeout an empty worker list is reported (fail-closed).
const READINESS_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Most connections served at once. Past this the listener stops accepting and new connections
/// wait in the kernel's listen backlog until a slot frees.
///
/// Each connection holds its slot for at most the read, probe and write deadlines above (5 s),
/// so this many idle clients delay a probe by that long at worst, and fewer delay it not at all.
/// A worker gateway polls with a 2 s timeout every 5 s, so ordinary monitoring needs a handful.
const MAX_CONNECTIONS: usize = 64;

/// Fixed liveness response: the process is up. Returned for paths other than
/// `/health/workers` and `/health/network` (and for empty or malformed requests).
const LIVENESS_RESPONSE: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";

/// Fallback body used only if the readiness payload (impossibly) fails to
/// serialize: report no ready workers so the gateway fails closed.
const READINESS_FALLBACK: &str = r#"{"version":1,"workers":[]}"#;

/// Where the healthcheck listener binds, as the operator wrote it.
///
/// Parsed from `--healthcheck` / `HEALTHCHECK_TCP_PORT`. A bare port is the pre-#1689 form and
/// binds IPv4 loopback; a full socket address is the operator's explicit interface choice. A
/// wildcard bind (`0.0.0.0:<port>`, `[::]:<port>`) therefore has to be written out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthcheckBind {
    /// A bare port: binds `127.0.0.1:<port>`.
    LegacyPort(u16),
    /// An explicit socket address (IPv4 or IPv6).
    Explicit(SocketAddr),
}

impl HealthcheckBind {
    /// The host a bare port binds.
    pub const LEGACY_HOST: Ipv4Addr = Ipv4Addr::LOCALHOST;

    /// The socket address this bind resolves to.
    pub fn socket_addr(self) -> SocketAddr {
        match self {
            Self::LegacyPort(port) => (Self::LEGACY_HOST, port).into(),
            Self::Explicit(addr) => addr,
        }
    }
}

/// A `--healthcheck` value that is neither a port nor a socket address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthcheckBindError(String);

impl fmt::Display for HealthcheckBindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid healthcheck bind `{}`: expected a port (binds 127.0.0.1) or a socket address such as 127.0.0.1:8080, [::1]:8080 or 0.0.0.0:8080",
            self.0
        )
    }
}

impl std::error::Error for HealthcheckBindError {}

impl FromStr for HealthcheckBind {
    type Err = HealthcheckBindError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        raw.parse::<u16>()
            .map(Self::LegacyPort)
            .or_else(|_| raw.parse::<SocketAddr>().map(Self::Explicit))
            .map_err(|_| HealthcheckBindError(raw.to_owned()))
    }
}

/// Readiness of a single worker, as reported by `GET /health/workers`.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub(crate) struct WorkerReadiness {
    /// The worker's id, independent of its position in the response array.
    worker_id: WorkerId,
    /// Whether the worker is up and accepting transactions.
    ///
    /// True only while the worker's RPC listeners are running, its id is
    /// in the current committee's worker range, that epoch has not shut down,
    /// and the node's mode admits submissions. An inactive validator reports
    /// false because its RPC handlers refuse every submission (issue #1514).
    /// Persistent components alone do not imply current readiness.
    accepting_transactions: bool,
}

impl WorkerReadiness {
    /// Construct one worker's readiness entry without exposing mutable fields.
    pub(crate) fn new(worker_id: WorkerId, accepting_transactions: bool) -> Self {
        Self { worker_id, accepting_transactions }
    }
}

/// Versioned envelope served at `GET /health/workers`.
///
/// The `workers` array reports every initialized worker by id. Workers outside
/// the active epoch remain in the list with a false accepting flag. An empty
/// array indicates that no workers are initialized or the probe timed out.
#[derive(Debug, Serialize)]
struct NodeReadiness {
    /// Envelope version; see [`READINESS_VERSION`].
    version: u32,
    /// Readiness for each known worker.
    workers: Vec<WorkerReadiness>,
}

impl NodeReadiness {
    /// Build the v1 envelope for a snapshot of all initialized workers.
    fn new(workers: Vec<WorkerReadiness>) -> Self {
        Self { version: READINESS_VERSION, workers }
    }
}

/// Serialize the v1 readiness body for all workers in the probe snapshot.
fn readiness_json(workers: Vec<WorkerReadiness>) -> String {
    let readiness = NodeReadiness::new(workers);
    serde_json::to_string(&readiness).unwrap_or_else(|_| READINESS_FALLBACK.to_string())
}

/// Bound readiness probing and fail closed if the snapshot cannot be acquired in time.
async fn probe_readiness<Fut>(probe: Fut) -> Vec<WorkerReadiness>
where
    Fut: Future<Output = Vec<WorkerReadiness>>,
{
    timeout(READINESS_PROBE_TIMEOUT, probe).await.unwrap_or_default()
}

/// Minimal HTTP health/readiness responder for service monitoring.
///
/// Binds a TCP address and serves liveness, `/health/workers` transaction readiness,
/// and `/health/network` cached swarm reachability. Uses raw TCP sockets for minimal
/// overhead and dependencies.
///
/// # Security Considerations
///
/// This endpoint accepts connections from any source. Liveness responds
/// unconditionally. Worker readiness reports worker id and transaction acceptance;
/// network readiness exposes aggregate reachability, configured worker ids, each swarm's
/// probe status and established-peer count. Neither route certifies consensus or sync readiness.
///
/// Operators choose the bind address: a bare port binds loopback; a specific interface or a
/// wildcard must be written out. The bound endpoint and its reach are reported at startup.
/// Firewalls are defense in depth. This service is off by default, but can be enabled through
/// the CLI node command. Up to [`MAX_CONNECTIONS`] connections are served concurrently, each
/// with read, probe and write deadlines, so idle clients cannot starve a probe unless they hold
/// every slot. There is no rate limiting. Connections are closed after the response.
///
/// To enable on node startup, use `telcoin-network node --healthcheck <PORT|ADDR>`.
/// See `telcoin-network-cli::node` for more info.
#[derive(Debug)]
pub(crate) struct HealthcheckServer;

impl HealthcheckServer {
    /// Spawns the health check server task and returns the bound address.
    ///
    /// Binds `bind` (a port of `0` lets the OS assign one).
    ///
    /// `worker_ready` is polled per readiness request for all initialized workers'
    /// current accepting states. It is a closure (rather than a concrete
    /// node handle) so the server stays decoupled from the engine and unit
    /// testable; the production call site captures the [`ExecutionNode`] handle.
    ///
    /// [`ExecutionNode`]: crate::engine::ExecutionNode
    ///
    /// # Network Binding
    ///
    /// [`HealthcheckBind::LegacyPort`] binds IPv4 loopback, so only this host (or this network
    /// namespace) can reach it. [`HealthcheckBind::Explicit`] binds exactly the written
    /// address: one interface, or every interface for a wildcard such as `0.0.0.0:<port>`. A
    /// bind failure is returned to the caller, which fails node startup (issue #1689).
    ///
    /// # Protocol
    ///
    /// Implements minimal HTTP/1.1 with three routes:
    /// - liveness (any other path): `200 OK`, body `"OK"`.
    /// - `GET /health/workers`: `200 OK`, `application/json` readiness envelope.
    /// - `GET /health/network`: cached network-only readiness, `200` reachable or `503` not-ready.
    ///
    /// `network_readiness` is published by the process-lifetime swarm monitor. Serving its
    /// snapshot never waits for a network command or implies consensus/sync readiness.
    pub(crate) async fn spawn<F, Fut>(
        task_spawner: TaskSpawner,
        bind: HealthcheckBind,
        worker_ready: F,
        network_readiness: watch::Receiver<NetworkReadiness>,
    ) -> eyre::Result<SocketAddr>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Vec<WorkerReadiness>> + Send,
    {
        let listener = TcpListener::bind(bind.socket_addr()).await?;
        let listen_on = listener.local_addr()?;
        tn_metrics::report_listener_bound("healthcheck", listen_on);
        info!(target: "epoch-manager", ?listen_on, "healthcheck listening");

        // wrap the listener in a stream so the accept loop is a testable seam
        // (`serve` below): production feeds it the real `TcpListenerStream`, and
        // tests feed it a stream that injects a failing accept.
        task_spawner.spawn_critical_task("healthcheck", async move {
            serve(
                TcpListenerStream::new(listener),
                worker_ready,
                network_readiness,
                MAX_CONNECTIONS,
            )
            .await;
            Ok(())
        });

        Ok(listen_on)
    }
}

/// Drive the accept loop over a stream of accepted connections.
///
/// Serves up to `max_connections` connections concurrently (see [`serve_connection`]). Every
/// connection is a future polled by this one task, so the size of the in-flight set is the
/// number of connections being served; while it is full the accept stream is not polled, and the
/// kernel queues new connections in the listen backlog. A finished connection frees its slot.
///
/// A transient `accept()` error (fd exhaustion `EMFILE`/`ENFILE`,
/// `ECONNABORTED`, `EINTR`, `ENOBUFS`) is logged and skipped: the loop must
/// keep serving. The caller spawns this as a *critical* task, so ending the
/// loop would resolve the task `Ok` and notify a whole-node shutdown - exactly
/// the outage this endpoint is supposed to warn about. This mirrors the metrics
/// server (`tn_metrics::server`), whose accept loop swallows the same errors.
async fn serve<S, F, Fut>(
    mut incoming: S,
    worker_ready: F,
    network_readiness: watch::Receiver<NetworkReadiness>,
    max_connections: usize,
) where
    S: Stream<Item = std::io::Result<TcpStream>> + Unpin,
    F: Fn() -> Fut,
    Fut: Future<Output = Vec<WorkerReadiness>>,
{
    // connections borrow the probe and the readiness receiver from this frame, so dropping the
    // task (node shutdown) drops every connection with it and no per-connection task outlives it
    let mut in_flight = FuturesUnordered::new();
    let mut accepting = true;
    loop {
        tokio::select! {
            Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
            accepted = incoming.next(), if accepting && in_flight.len() < max_connections => {
                match accepted {
                    Some(Ok(socket)) => in_flight.push(serve_connection(
                        socket,
                        &worker_ready,
                        &network_readiness,
                    )),
                    // transient accept errors (e.g. fd exhaustion) must not kill the node
                    Some(Err(e)) => debug!(target: "epoch-manager", ?e, "healthcheck accept error"),
                    // the production `TcpListenerStream` is infinite; a finite test stream ends
                    // here once drained, and the loop ends after its last connection
                    None => accepting = false,
                }
            }
            else => break,
        }
    }
}

/// Answer one connection, then close it.
///
/// Routes `/health/workers` to transaction readiness, `/health/network` to cached swarm
/// reachability, and other paths to liveness. The read, the readiness probe and the write each
/// have a deadline, which bounds how long the connection holds its slot in [`serve`].
async fn serve_connection<F, Fut>(
    mut socket: TcpStream,
    worker_ready: &F,
    network_readiness: &watch::Receiver<NetworkReadiness>,
) where
    F: Fn() -> Fut,
    Fut: Future<Output = Vec<WorkerReadiness>>,
{
    // treat a timeout/error/empty read as "no path" and fall through to the liveness response
    let mut buf = [0u8; REQUEST_READ_BUF];
    let n = timeout(REQUEST_READ_TIMEOUT, socket.read(&mut buf))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(0);

    let path = buf.get(..n).and_then(request_path);
    let response = if path.is_some_and(|path| path == WORKERS_PATH) {
        // if the probe cannot resolve quickly (e.g. the engine lock is held during an epoch
        // transition) report not-ready rather than hold the slot
        let body = readiness_json(probe_readiness(worker_ready()).await);
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body,
        )
        .into_bytes()
    } else if path.is_some_and(|path| path == NETWORK_PATH) {
        let readiness = network_readiness.borrow().clone();
        let status = if readiness.is_reachable() { "200 OK" } else { "503 Service Unavailable" };
        let body = serde_json::to_string(&readiness)
            .unwrap_or_else(|_| r#"{"version":1,"status":"not_ready"}"#.to_string());
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body,
        )
        .into_bytes()
    } else {
        LIVENESS_RESPONSE.to_vec()
    };
    // ignore write errors (client disconnect); the deadline frees the slot of a client that
    // stops reading
    let _ = timeout(REQUEST_READ_TIMEOUT, socket.write_all(&response)).await;
}

/// Extract the request-target (path) from the first line of an HTTP request.
///
/// Returns `None` when `request` is not valid UTF-8 or has no well-formed
/// request line (`METHOD SP PATH SP VERSION`).
fn request_path(request: &[u8]) -> Option<&str> {
    let line = std::str::from_utf8(request).ok()?.lines().next()?;
    let target = line.split_whitespace().nth(1)?;
    // ignore any query string so e.g. `/health/workers?probe=1` still routes
    Some(target.split_once('?').map_or(target, |(path, _query)| path))
}

#[cfg(test)]
mod tests {
    use std::{
        io::ErrorKind,
        net::{IpAddr, Ipv4Addr},
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    use super::{
        probe_readiness, readiness_json, request_path, serve, HealthcheckBind, HealthcheckServer,
        WorkerReadiness, MAX_CONNECTIONS,
    };
    use crate::network_readiness::NetworkReadiness;
    use futures::StreamExt;
    use tn_types::TaskManager;

    /// Send `request` to the spawned server at `addr` and return the response.
    async fn roundtrip(addr: std::net::SocketAddr, request: &[u8]) -> eyre::Result<String> {
        tokio::time::timeout(Duration::from_millis(500), async move {
            let mut stream = TcpStream::connect(addr).await?;
            stream.write_all(request).await?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await?;
            Ok::<String, eyre::Error>(String::from_utf8_lossy(&response).into_owned())
        })
        .await?
    }

    /// Liveness responds without polling the worker readiness probe.
    #[tokio::test]
    async fn test_tcp_healthcheck() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let task_spawner = task_manager.get_spawner();

        // liveness path never polls the readiness probe
        let addr = HealthcheckServer::spawn(
            task_spawner.clone(),
            HealthcheckBind::LegacyPort(0),
            futures::future::pending,
            tokio::sync::watch::channel(crate::network_readiness::NetworkReadiness::pending()).1,
        )
        .await?;

        let response = roundtrip(addr, b"GET / HTTP/1.1\r\n\r\n").await?;

        // verify http status line
        assert!(response.starts_with("HTTP/1.1 200 OK"), "Expected 200 OK, got: {}", response);
        // verify body
        assert!(response.ends_with("OK"), "Expected body 'OK', got: {}", response);
        // verify content-length header
        assert!(
            response.contains("Content-Length: 2"),
            "Missing or incorrect Content-Length header"
        );

        Ok(())
    }

    /// Worker readiness preserves the transaction rejection snapshot.
    #[tokio::test]
    async fn test_health_workers_reports_not_ready() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let task_spawner = task_manager.get_spawner();

        let addr = HealthcheckServer::spawn(
            task_spawner.clone(),
            HealthcheckBind::LegacyPort(0),
            || async { vec![WorkerReadiness::new(0, false)] },
            tokio::sync::watch::channel(crate::network_readiness::NetworkReadiness::pending()).1,
        )
        .await?;

        let response = roundtrip(addr, b"GET /health/workers HTTP/1.1\r\n\r\n").await?;

        assert!(response.starts_with("HTTP/1.1 200 OK"), "Expected 200 OK, got: {}", response);
        assert!(
            response.contains("Content-Type: application/json"),
            "Expected json content type, got: {}",
            response
        );
        let body =
            response.split_once("\r\n\r\n").ok_or_else(|| eyre::eyre!("response has no body"))?.1;
        assert_eq!(
            body,
            r#"{"version":1,"workers":[{"worker_id":0,"accepting_transactions":false}]}"#
        );

        Ok(())
    }

    /// Cached reachability fails closed, preserves liveness, and publishes subsequent recovery.
    #[tokio::test]
    async fn network_health_serves_cached_readiness_and_recovery() -> eyre::Result<()> {
        use crate::network_readiness::monitor;
        use std::{
            future::{pending, ready},
            time::Duration,
        };
        let tasks = tn_types::TaskManager::new("network-health-test");
        let (publisher, mut readiness) = tokio::sync::watch::channel(NetworkReadiness::pending());
        let addr = HealthcheckServer::spawn(
            tasks.get_spawner(),
            HealthcheckBind::LegacyPort(0),
            futures::future::pending,
            readiness.clone(),
        )
        .await?;
        let disconnected =
            roundtrip(addr, b"GET /health/network HTTP/1.1\r\nHost: localhost\r\n\r\n").await?;
        assert!(disconnected.starts_with("HTTP/1.1 503 Service Unavailable"));
        assert!(disconnected.contains("\"status\":\"not_ready\""));
        let delayed =
            tokio::spawn(monitor(publisher.clone(), pending::<Result<usize, ()>>, || {
                vec![(7, pending::<Result<usize, ()>>())]
            }));
        tokio::task::yield_now().await;
        let live = tokio::time::timeout(
            Duration::from_secs(1),
            roundtrip(addr, b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"),
        )
        .await??;
        assert!(live.starts_with("HTTP/1.1 200 OK"));
        delayed.abort();
        assert!(delayed.await.is_err());
        readiness.borrow_and_update();
        let monitor = tokio::spawn(monitor(
            publisher,
            || ready(Ok::<_, ()>(1)),
            || vec![(7, ready(Ok::<_, ()>(1)))],
        ));
        readiness.changed().await?;
        let connected =
            roundtrip(addr, b"GET /health/network HTTP/1.1\r\nHost: localhost\r\n\r\n").await?;
        assert!(connected.starts_with("HTTP/1.1 200 OK"));
        assert!(connected.contains("\"status\":\"reachable\""));
        assert!(connected.contains("\"worker_id\":7"));
        monitor.abort();
        assert!(monitor.await.is_err());
        Ok(())
    }

    /// Worker readiness reports each worker's independent transaction acceptance state.
    #[tokio::test]
    async fn test_health_workers_reports_ready() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let task_spawner = task_manager.get_spawner();

        let addr = HealthcheckServer::spawn(
            task_spawner.clone(),
            HealthcheckBind::LegacyPort(0),
            || async { vec![WorkerReadiness::new(0, true), WorkerReadiness::new(1, false)] },
            tokio::sync::watch::channel(crate::network_readiness::NetworkReadiness::pending()).1,
        )
        .await?;

        let response = roundtrip(addr, b"GET /health/workers HTTP/1.1\r\n\r\n").await?;

        let body =
            response.split_once("\r\n\r\n").ok_or_else(|| eyre::eyre!("response has no body"))?.1;
        assert_eq!(
            body,
            r#"{"version":1,"workers":[{"worker_id":0,"accepting_transactions":true},{"worker_id":1,"accepting_transactions":false}]}"#
        );

        Ok(())
    }

    /// Regression for #943: a failed `accept()` must not end the loop.
    ///
    /// Before the fix the accept loop was `while let Ok(..) = accept()`, so the
    /// first `Err` fell out of the loop, the critical task resolved `Ok`, and
    /// the whole node was shut down. Inject a failing accept ahead of a real
    /// listener and assert the endpoint still serves the next connection.
    #[tokio::test]
    async fn test_accept_error_does_not_end_loop() -> eyre::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        // a transient accept() error (fd exhaustion, ECONNABORTED, ...) followed
        // by the real listener stream. `Box::pin` makes the chained stream Unpin.
        let incoming = Box::pin(
            futures::stream::once(async {
                Err::<tokio::net::TcpStream, _>(std::io::Error::other("simulated accept error"))
            })
            .chain(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let handle = tokio::spawn(async move {
            serve(
                incoming,
                || async { Vec::new() },
                tokio::sync::watch::channel(crate::network_readiness::NetworkReadiness::pending())
                    .1,
                MAX_CONNECTIONS,
            )
            .await
        });

        // the loop logged+skipped the injected error and kept serving
        let response = roundtrip(addr, b"GET / HTTP/1.1\r\n\r\n").await?;
        assert!(
            response.starts_with("HTTP/1.1 200 OK"),
            "endpoint should still serve after a failed accept, got: {response}"
        );
        assert!(response.ends_with("OK"), "expected liveness body 'OK', got: {response}");

        // the serve loop is still running (it did not resolve on the error)
        assert!(!handle.is_finished(), "accept error must not end the serve loop");
        handle.abort();

        Ok(())
    }

    #[test]
    fn test_readiness_payload_contract() {
        // Lock the exact wire contract: snake_case keys, version 1, per-worker entries.
        assert_eq!(
            readiness_json(vec![WorkerReadiness::new(0, true)]),
            r#"{"version":1,"workers":[{"worker_id":0,"accepting_transactions":true}]}"#,
        );
        assert_eq!(
            readiness_json(vec![WorkerReadiness::new(0, false)]),
            r#"{"version":1,"workers":[{"worker_id":0,"accepting_transactions":false}]}"#,
        );
        assert_eq!(
            readiness_json(vec![WorkerReadiness::new(0, true), WorkerReadiness::new(1, true)]),
            r#"{"version":1,"workers":[{"worker_id":0,"accepting_transactions":true},{"worker_id":1,"accepting_transactions":true}]}"#,
        );
        assert_eq!(readiness_json(Vec::new()), r#"{"version":1,"workers":[]}"#);
    }

    /// A stalled snapshot must not advertise any worker as accepting transactions.
    #[tokio::test(start_paused = true)]
    async fn test_readiness_probe_timeout_fails_closed() {
        let workers = probe_readiness(futures::future::pending()).await;
        assert!(workers.is_empty());
    }

    #[test]
    fn test_request_path_parsing() {
        assert_eq!(request_path(b"GET /health/workers HTTP/1.1\r\n\r\n"), Some("/health/workers"));
        assert_eq!(request_path(b"POST /health/workers HTTP/1.1\r\n\r\n"), Some("/health/workers"));
        assert_eq!(
            request_path(b"GET /health/workers?probe=1 HTTP/1.1\r\n\r\n"),
            Some("/health/workers")
        );
        assert_eq!(request_path(b"GET / HTTP/1.1\r\n\r\n"), Some("/"));
        assert_eq!(request_path(b""), None);
        assert_eq!(request_path(b"garbage"), None);
    }

    /// A readiness receiver that stays pending, for spawn calls that only need liveness.
    fn pending_readiness() -> tokio::sync::watch::Receiver<NetworkReadiness> {
        tokio::sync::watch::channel(NetworkReadiness::pending()).1
    }

    /// A bare port binds IPv4 loopback and still serves every existing route.
    #[tokio::test]
    async fn legacy_port_binds_loopback_and_serves_existing_routes() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let addr = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            HealthcheckBind::LegacyPort(0),
            || async { vec![WorkerReadiness::new(0, true)] },
            pending_readiness(),
        )
        .await?;

        assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST), "a bare port must bind loopback");
        let workers = roundtrip(addr, b"GET /health/workers HTTP/1.1\r\n\r\n").await?;
        assert!(workers.starts_with("HTTP/1.1 200 OK"), "got: {workers}");
        assert!(workers.contains("\"accepting_transactions\":true"), "got: {workers}");
        let network = roundtrip(addr, b"GET /health/network HTTP/1.1\r\n\r\n").await?;
        assert!(network.starts_with("HTTP/1.1 503 Service Unavailable"), "got: {network}");
        let liveness = roundtrip(addr, b"GET / HTTP/1.1\r\n\r\n").await?;
        assert!(liveness.starts_with("HTTP/1.1 200 OK"), "got: {liveness}");
        assert!(liveness.ends_with("OK"), "got: {liveness}");
        Ok(())
    }

    /// An explicit IPv6 loopback bind opens nothing on IPv4.
    #[tokio::test]
    async fn explicit_ipv6_loopback_bind_is_not_reachable_over_ipv4() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let bind: HealthcheckBind = "[::1]:0".parse()?;
        let spawned = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            bind,
            || async { Vec::new() },
            pending_readiness(),
        )
        .await;
        // a host without an IPv6 loopback cannot exercise this case
        let ipv6_unavailable = spawned
            .as_ref()
            .err()
            .and_then(|err| err.downcast_ref::<std::io::Error>())
            .is_some_and(|err| {
                err.kind() == ErrorKind::AddrNotAvailable || err.kind() == ErrorKind::Unsupported
            });
        if ipv6_unavailable {
            tracing::debug!(target: "epoch-manager", "no IPv6 loopback on this host; skipping");
            return Ok(());
        }
        let addr = spawned?;
        assert!(addr.is_ipv6() && addr.ip().is_loopback(), "got: {addr}");
        let liveness = roundtrip(addr, b"GET / HTTP/1.1\r\n\r\n").await?;
        assert!(liveness.starts_with("HTTP/1.1 200 OK"), "got: {liveness}");
        let over_ipv4 = tokio::time::timeout(
            Duration::from_millis(500),
            TcpStream::connect((Ipv4Addr::LOCALHOST, addr.port())),
        )
        .await;
        assert!(
            over_ipv4.ok().and_then(Result::ok).is_none(),
            "an IPv6 loopback bind must not accept IPv4 connections"
        );
        Ok(())
    }

    /// An explicit IPv4 loopback bind reports the requested address with the assigned port.
    #[tokio::test]
    async fn explicit_ipv4_loopback_bind_reports_requested_address() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let addr = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            HealthcheckBind::Explicit((Ipv4Addr::LOCALHOST, 0).into()),
            || async { Vec::new() },
            pending_readiness(),
        )
        .await?;
        assert_eq!(addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_ne!(addr.port(), 0);
        Ok(())
    }

    /// A bind on an address that is already taken is an error, not a silent skip.
    #[tokio::test]
    async fn bind_failure_is_an_error() -> eyre::Result<()> {
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = taken.local_addr()?.port();
        let task_manager = TaskManager::default();
        let result = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            HealthcheckBind::Explicit((Ipv4Addr::LOCALHOST, port).into()),
            || async { Vec::new() },
            pending_readiness(),
        )
        .await;
        assert!(result.is_err(), "binding a taken port must fail");
        Ok(())
    }

    /// The flag value parses as a bare port (loopback) or an explicit socket address.
    #[test]
    fn healthcheck_bind_parses_port_and_socket_forms() -> eyre::Result<()> {
        let legacy: HealthcheckBind = "8080".parse()?;
        assert_eq!(legacy, HealthcheckBind::LegacyPort(8080));
        assert_eq!(legacy.socket_addr(), "127.0.0.1:8080".parse::<std::net::SocketAddr>()?);
        ["0.0.0.0:8080", "[::1]:8080", "10.10.0.21:8080"].into_iter().try_for_each(
            |raw| -> eyre::Result<()> {
                let explicit: HealthcheckBind = raw.parse()?;
                assert_eq!(explicit, HealthcheckBind::Explicit(raw.parse()?));
                assert_eq!(explicit.socket_addr(), raw.parse::<std::net::SocketAddr>()?);
                Ok(())
            },
        )?;
        ["127.0.0.1", "nope", "70000", ""].into_iter().for_each(|raw| {
            let error = raw.parse::<HealthcheckBind>().err();
            assert!(
                error.as_ref().is_some_and(|err| err.to_string().contains(raw)),
                "{raw:?} must be rejected, got {error:?}"
            );
        });
        Ok(())
    }

    /// An explicit `0.0.0.0` bind listens on every IPv4 interface, loopback included.
    #[tokio::test]
    async fn explicit_wildcard_bind_listens_on_every_interface() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let addr = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            "0.0.0.0:0".parse()?,
            || async { Vec::new() },
            pending_readiness(),
        )
        .await?;
        assert!(addr.is_ipv4() && addr.ip().is_unspecified(), "got: {addr}");
        let liveness =
            roundtrip((Ipv4Addr::LOCALHOST, addr.port()).into(), b"GET / HTTP/1.1\r\n\r\n").await?;
        assert!(liveness.starts_with("HTTP/1.1 200 OK"), "got: {liveness}");
        Ok(())
    }

    /// Idle clients do not hold up a probe on another connection (#1729).
    ///
    /// None of the idle connections sends a request, so a serial accept loop would wait out the
    /// 2 s request deadline on each before it read the probe. Served concurrently, the probe is
    /// answered within `roundtrip`'s 500 ms budget while every idle connection is still open.
    #[tokio::test]
    async fn idle_connections_do_not_delay_a_probe() -> eyre::Result<()> {
        let task_manager = TaskManager::default();
        let addr = HealthcheckServer::spawn(
            task_manager.get_spawner(),
            HealthcheckBind::LegacyPort(0),
            || async { vec![WorkerReadiness::new(0, true)] },
            pending_readiness(),
        )
        .await?;
        let idle = futures::future::try_join_all((0..8).map(|_| TcpStream::connect(addr))).await?;

        let workers = roundtrip(addr, b"GET /health/workers HTTP/1.1\r\n\r\n").await?;
        assert!(workers.contains("\"accepting_transactions\":true"), "got: {workers}");
        let liveness = roundtrip(addr, b"GET / HTTP/1.1\r\n\r\n").await?;
        assert!(liveness.starts_with("HTTP/1.1 200 OK"), "got: {liveness}");
        drop(idle);
        Ok(())
    }

    /// The listener stops accepting at its connection limit and resumes once a slot frees.
    #[tokio::test]
    async fn connections_in_flight_are_bounded() -> eyre::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(serve(
            tokio_stream::wrappers::TcpListenerStream::new(listener),
            || async { vec![WorkerReadiness::new(0, true)] },
            pending_readiness(),
            2,
        ));

        // two idle clients take both slots; the kernel accepts in connect order
        let first = TcpStream::connect(addr).await?;
        let second = TcpStream::connect(addr).await?;
        let probe = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await?;
            stream.write_all(b"GET /health/workers HTTP/1.1\r\n\r\n").await?;
            let mut response = Vec::new();
            stream.read_to_end(&mut response).await?;
            eyre::Ok(String::from_utf8_lossy(&response).into_owned())
        });
        // well inside the 2 s request deadline that would free the idle slots on its own
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!probe.is_finished(), "a third connection must wait while two hold both slots");

        // a closed client ends its connection at once, which frees a slot for the probe
        drop(first);
        let workers = tokio::time::timeout(Duration::from_secs(1), probe).await???;
        assert!(workers.contains("\"accepting_transactions\":true"), "got: {workers}");
        assert!(!server.is_finished(), "the accept loop keeps running");
        drop(second);
        server.abort();
        Ok(())
    }
}
