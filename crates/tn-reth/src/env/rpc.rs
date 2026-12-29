//! RPC server construction and startup for the node's public JSON-RPC endpoint.
//!
//! TN assembles reth's RPC builder stack over the worker's transaction pool and the
//! [`WorkerNetwork`] shim; there is no engine namespace because consensus drives execution
//! directly. Namespace exposure, transport limits, and the `eth` API knobs (gas cap, proof
//! window, cache sizes) come from the CLI allowlist (`crate::cli`) via `node_config().rpc`.
//!
//! Note: [`RethEnv::get_rpc_server`] swallows a failure to merge the TN-specific module at
//! `error!` level; the server still starts and serves the standard namespaces with the TN
//! module missing. The corrected `eth_feeHistory` install (`crate::rpc_fee_history`),
//! the `--rpc.txfeecap` guard install (`crate::rpc_fee_cap`), the epoch-fee
//! gas-price quote install (`crate::rpc_gas_price`), and the corrected
//! `eth_fillTransaction` install (`crate::rpc_fill_transaction`) return an error
//! instead of logging. The installs' coverage is structural: the same module config drives the
//! module build and each handler replacement, so every transport that serves the eth
//! namespace gets the corrected and guarded methods, and a transport without the
//! namespace has no eth methods to correct or guard. The `Result` keeps a future
//! registration failure from passing silently (issues #1231, #1160).
//! Epoch-priced simulation replacements also return registration errors. The eth
//! methods (`crate::rpc_call`, `crate::rpc_bundle`), debug methods (`crate::rpc_debug`) and
//! trace methods (`crate::rpc_trace`) are installed only on transports configured to expose
//! their corresponding namespace, as is the execution-witness guard (`crate::rpc_witness`).
//! With `--forward-txs`, the submission install is the forwarding handler
//! (`crate::rpc_tx_forward`) instead of the fee-cap guard: it enforces the same cap, then
//! relays to the configured validators rather than delegating to the local pool.
//!
//! Endpoints are derived per worker: [`RethEnv::start_rpc`] shifts the operator's
//! configured http/ws ports into a per-worker band and suffixes the IPC path with the
//! worker id, so every worker in one process binds distinct endpoints. Before this
//! derivation every worker started the one shared `NodeConfig.rpc`: the second worker
//! unlinked worker 0's IPC socket silently (reth removes the file before it binds) and
//! a fixed http/ws port failed the node with `AddrInUse` (issue #1287).

use std::sync::Arc;

use jsonrpsee::Methods;
use reth_provider::providers::BlockchainProvider;
use reth_rpc::{
    eth::{EthApi, EthApiBuilder},
    RPCApi,
};
use reth_rpc_api::RpcApiServer as _;
use reth_rpc_builder::{
    config::RethRpcServerConfig as _, RethRpcModule, RpcModuleBuilder, RpcModuleSelection,
    RpcServerHandle,
};
use reth_rpc_eth_api::RpcNodeCore;
use reth_rpc_eth_types::{EthConfig, EthStateCache};
use reth_transaction_pool::{blobstore::DiskFileBlobStore, EthTransactionPool};
use tn_types::{gas_accumulator::WorkerBaseFee, NodeMode, WorkerId};

use crate::{
    error::{TnRethError, TnRethResult},
    evm::TnEvmConfig,
    rpc_blocking::RpcBlockingPool,
    rpc_bundle::{BundleWithEpochBaseFee, EpochBundleServer as _},
    rpc_call::{EpochSimulationServer as _, SimulationWithEpochBaseFee},
    rpc_debug::{DebugSimulationWithEpochBaseFee, EpochDebugSimulationServer as _},
    rpc_fee_cap::{CappedEthSubmitServer as _, EthSubmitWithCap, TxFeeCapWei},
    rpc_fee_history::{EpochFeeHistoryServer as _, FeeHistoryWithEpochBaseFee},
    rpc_fill_transaction::{EpochFillTransactionServer as _, FillTransactionWithEpochBaseFee},
    rpc_gas_price::{EpochGasPriceServer as _, GasPriceWithEpochBaseFee},
    rpc_trace::{EpochTraceSimulationServer as _, TraceSimulationWithEpochBaseFee},
    rpc_tx_forward::{EthSubmitForwarded, ForwardMirror, ForwardedEthSubmitServer as _},
    rpc_witness::{ExecutionWitnessGuard, GuardedExecutionWitnessServer as _},
    traits::{TNExecution, TelcoinNode},
    worker::WorkerNetwork,
    RethEnv, RpcServer, WorkerTxPool,
};

/// Port distance between per-worker RPC endpoint bands.
///
/// reth's `--instance` shifts `http_port` down by `instance - 1` and `ws_port` up by
/// `2 * (instance - 1)`, with `instance` capped at 200 (reth v1.11.3,
/// `NodeConfig::instance`), so instance offsets span at most 199 ports on either side
/// of the configured default. Striding workers by 200 http ports (and 400 ws ports,
/// mirroring reth's doubled ws arithmetic) keeps every `(instance, worker)` pair on a
/// distinct port: an instance offset moves inside a band, a worker offset moves between
/// bands, and the bands never touch.
const WORKER_PORT_STRIDE: u32 = 200;

/// The transport a worker port derivation applies to.
///
/// Picks the shift direction: http bands stride downward from the operator's port and
/// ws bands stride upward at twice the distance, the same directions reth's
/// `--instance` arithmetic uses. Cross-transport distinctness comes from the base
/// order [`worker_rpc_server_args`] enforces (`ws_port >= http_port` when both
/// transports are enabled on fixed ports): every derived http port stays at or below
/// the http base and every derived ws port at or above the ws base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkerRpcTransport {
    /// The http listener; bands stride downward.
    Http,
    /// The ws listener; bands stride upward at `2 * WORKER_PORT_STRIDE`.
    Ws,
}

impl WorkerRpcTransport {
    /// The transport name carried into [`TnRethError::WorkerRpcPort`].
    const fn name(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Ws => "ws",
        }
    }
}

/// Shift a configured listener port into `worker_id`'s band.
///
/// A port of zero is the OS-assigned sentinel (`--with-unused-ports` sets it) and every
/// bind on port zero already yields a distinct socket, so zero passes through
/// unchanged. A shifted http port that leaves `1024..=u16::MAX` (the floor is the top
/// of the privileged range, which a non-root process cannot bind) or a shifted ws port
/// that leaves `1..=u16::MAX` is an error: failing startup loudly, with the worker and
/// offset named, beats wrapping into a port another worker or instance owns (issue
/// #1287's silent-collision class) or dying later in the bind with a bare permission
/// error.
fn worker_shifted_port(
    port: u16,
    worker_id: WorkerId,
    transport: WorkerRpcTransport,
) -> TnRethResult<u16> {
    if port == 0 {
        Ok(0)
    } else {
        // Max offset is 65_535 * 400, far under `u32::MAX`, so the multiplication
        // cannot overflow; the checked shift and the floor filter are the only
        // validity checks needed.
        let offset = match transport {
            WorkerRpcTransport::Http => u32::from(worker_id) * WORKER_PORT_STRIDE,
            WorkerRpcTransport::Ws => u32::from(worker_id) * WORKER_PORT_STRIDE * 2,
        };
        let shifted = match transport {
            WorkerRpcTransport::Http => u32::from(port).checked_sub(offset),
            WorkerRpcTransport::Ws => u32::from(port).checked_add(offset),
        };
        // The downward http band must stop above the privileged range; the upward ws
        // band can never go below its base, so its floor is the whole valid range.
        let floor = match transport {
            WorkerRpcTransport::Http => 1024,
            WorkerRpcTransport::Ws => 1,
        };
        shifted
            .filter(|shifted| *shifted >= floor)
            .and_then(|shifted| u16::try_from(shifted).ok())
            .ok_or(TnRethError::WorkerRpcPort {
                worker_id,
                transport: transport.name(),
                base: port,
                offset,
            })
    }
}

/// Derive one worker's RPC server args from the operator's configured args.
///
/// Worker 0 keeps the operator's values unchanged, so single-worker nodes and existing
/// tooling see exactly the configured endpoints. A worker above 0 gets:
///
/// - `http_port` shifted down by `200 * worker_id` when the http server is enabled;
/// - `ws_port` shifted up by `400 * worker_id` when the ws server is enabled;
/// - `ipcpath` suffixed with `-w{worker_id}` when the IPC server is enabled;
/// - when http and ws share one port, `ws_allowed_origins` falling back to `http_corsdomain` and
///   `http_corsdomain` falling back to `ws_allowed_origins`: the shared server applies whichever
///   list is set to both transports.
///
/// When both http and ws are enabled on fixed (non-zero) ports, the derivation needs
/// `ws_port >= http_port` (reth's own default layout; equality is the shared http+ws
/// server): http bands stride down and ws bands stride up, so inverted bases would
/// let one worker's http band land on another worker's ws band. The first derived
/// worker refuses startup loudly ([`TnRethError::WorkerRpcPortOrder`]) instead of
/// colliding at bind time.
///
/// A disabled transport keeps its configured value: it never binds, so a port that a
/// shift would push out of range must not fail startup. Under `--with-unused-ports`
/// the http/ws ports are zero (OS-assigned, distinct per bind) and the one random
/// IPC path gets the per-worker suffix, so all derived endpoints stay distinct there
/// too. reth's `--instance` offsets are already applied to `base` at config build
/// (`RethConfig::new`), and the worker stride clears the whole instance range
/// ([`WORKER_PORT_STRIDE`]), so combining the two flags cannot collide either.
fn worker_rpc_server_args(
    base: &reth_node_core::args::RpcServerArgs,
    worker_id: WorkerId,
) -> TnRethResult<reth_node_core::args::RpcServerArgs> {
    let base = base.clone();
    let inverted_fixed_bases = base.http
        && base.ws
        && base.http_port != 0
        && base.ws_port != 0
        && base.ws_port < base.http_port;
    match () {
        _ if worker_id == 0 => Ok(base),
        _ if inverted_fixed_bases => Err(TnRethError::WorkerRpcPortOrder {
            worker_id,
            http: base.http_port,
            ws: base.ws_port,
        }),
        _ => {
            let http_port = if base.http {
                worker_shifted_port(base.http_port, worker_id, WorkerRpcTransport::Http)?
            } else {
                base.http_port
            };
            let ws_port = if base.ws {
                worker_shifted_port(base.ws_port, worker_id, WorkerRpcTransport::Ws)?
            } else {
                base.ws_port
            };
            let ipcpath = if base.ipcdisable {
                base.ipcpath.clone()
            } else {
                format!("{}-w{worker_id}", base.ipcpath)
            };
            // On a shared http+ws port reth applies one list to both transports: `--ws.origins`,
            // or `--http.corsdomain` when only that is set. The shift puts this worker's http and
            // ws on separate servers, which read only their own flag, so carry the list worker 0
            // applies to each. Without it, the ws server accepts every origin, and the http
            // server sends no CORS headers when only `--ws.origins` is set.
            let shared_port = base.http && base.ws && base.http_port == base.ws_port;
            let (http_corsdomain, ws_allowed_origins) = if shared_port {
                (
                    base.http_corsdomain.clone().or_else(|| base.ws_allowed_origins.clone()),
                    base.ws_allowed_origins.clone().or_else(|| base.http_corsdomain.clone()),
                )
            } else {
                (base.http_corsdomain.clone(), base.ws_allowed_origins.clone())
            };
            Ok(reth_node_core::args::RpcServerArgs {
                http_port,
                ws_port,
                ipcpath,
                http_corsdomain,
                ws_allowed_origins,
                ..base
            })
        }
    }
}

/// How long [`ipc_socket_is_live`] waits for its connection.
const IPC_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// Whether a process is listening on the IPC socket at `path`.
///
/// A live Unix socket accepts the connection; a stale socket file refuses it and a missing one
/// does not exist, and both of those reth replaces when it listens. A listener whose backlog is
/// full neither accepts nor refuses: the connect fails with `EAGAIN` (Linux) or does not finish,
/// so that and a connect still pending after [`IPC_PROBE_TIMEOUT`] count as live. The probe
/// never blocks the runtime. Named pipes on Windows are not probed.
async fn ipc_socket_is_live(path: &str) -> bool {
    #[cfg(unix)]
    {
        match tokio::time::timeout(IPC_PROBE_TIMEOUT, tokio::net::UnixStream::connect(path)).await {
            Ok(Ok(_)) => true,
            Ok(Err(err)) => err.kind() == std::io::ErrorKind::WouldBlock,
            Err(_elapsed) => true,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// Apply the operator's [`EthConfig`] values to the `eth` API builder.
///
/// Mirrors `EthApiCtx::eth_api_builder` (reth v1.11.3, `crates/node/builder/src/rpc.rs`),
/// which TN's launch path does not run. Without this, each `--rpc.*` eth flag parses and
/// then silently keeps the reth default (#1156).
///
/// Three deltas against reth's reference:
/// - cache: TN spawns no shared state cache up front, so the configured sizes go in as
///   `eth_state_cache_config` for `build` to spawn from. Equivalent for TN, which has no other
///   consumer of the cache.
/// - `send_raw_transaction_sync_timeout`: applied here, absent from reth's reference. No CLI flag
///   feeds it yet, so it re-applies the default (forward compatibility).
/// - task spawner: reth injects its own; TN sets one in `get_rpc_server`, so the API's blocking
///   work runs on the server's own blocking pool (`rpc_blocking.rs`).
fn apply_eth_config<N: RpcNodeCore, Rpc, NextEnv>(
    builder: EthApiBuilder<N, Rpc, NextEnv>,
    config: EthConfig,
) -> EthApiBuilder<N, Rpc, NextEnv> {
    builder
        .gas_cap(config.rpc_gas_cap.into())
        .max_simulate_blocks(config.rpc_max_simulate_blocks)
        .eth_proof_window(config.eth_proof_window)
        .eth_state_cache_config(config.cache)
        .fee_history_cache_config(config.fee_history_cache)
        .proof_permits(config.proof_permits)
        .gas_oracle_config(config.gas_oracle)
        .max_batch_size(config.max_batch_size)
        .max_blocking_io_requests(config.max_blocking_io_requests)
        .pending_block_kind(config.pending_block_kind)
        .raw_tx_forwarder(config.raw_tx_forwarder)
        .send_raw_transaction_sync_timeout(config.send_raw_transaction_sync_timeout)
        .evm_memory_limit(config.rpc_evm_memory_limit)
        .force_blob_sidecar_upcasting(config.force_blob_sidecar_upcasting)
}

impl RethEnv {
    /// Build and return the RPC server for the instance.
    /// This probably needs better abstraction.
    ///
    /// `base_fee` is this worker's per-query epoch base-fee handle: the corrected
    /// `eth_feeHistory` answers its next-block entry through it (`crate::rpc_fee_history`),
    /// `eth_gasPrice` / `eth_maxPriorityFeePerGas` quote it directly
    /// (`crate::rpc_gas_price`), and `eth_fillTransaction` fills missing fee fields
    /// from it (`crate::rpc_fill_transaction`). Each request resolves the current
    /// accumulator slot, so fee defaults and quotes track worker-count changes
    /// without retaining a detached `BaseFeeContainer` clone (issue #1282).
    ///
    /// Worker admission comes from `network` and runs first on every raw transaction
    /// submission: a worker removed from the committee answers `worker is inactive`
    /// (#1505). `node_mode` then reads live consensus participation state. Inactive
    /// validators refuse admission before pool insertion; active validators and
    /// forwarding observers retain their handlers.
    ///
    /// Errors when the corrected fee-history method, the `--rpc.txfeecap` guard
    /// (`crate::rpc_fee_cap`) or, with `--forward-txs`, the forwarding handler
    /// (`crate::rpc_tx_forward`), the epoch-fee gas-price quotes, or the corrected
    /// fill-transaction method cannot replace the stock eth handlers.
    pub fn get_rpc_server(
        &self,
        transaction_pool: WorkerTxPool,
        network: WorkerNetwork,
        base_fee: WorkerBaseFee,
        node_mode: impl Fn() -> NodeMode + Send + Sync + 'static,
        other: impl Into<Methods>,
    ) -> eyre::Result<RpcServer> {
        let admission = network.rpc_admission();
        // the `--forward-txs-mirror` copy goes into this worker's pool
        let mirror =
            self.inner.tx_forwarder.as_ref().filter(|forwarder| forwarder.mirror()).map(|_| {
                ForwardMirror::new(transaction_pool.clone(), self.inner.task_spawner.clone())
            });
        let transaction_pool: EthTransactionPool<
            BlockchainProvider<TelcoinNode>,
            DiskFileBlobStore,
            TnEvmConfig,
        > = transaction_pool.into();
        let tn_execution = Arc::new(TNExecution);
        // RPC transaction pool insertion batching is configured by the txpool CLI args.
        let eth_config = self
            .node_config()
            .rpc
            .eth_config()
            .max_batch_size(self.node_config().txpool.max_batch_size);
        // This server's blocking work runs on a pool of its own (`rpc_blocking.rs`), so it cannot
        // take the blocking threads block execution and certificate validation use, nor those of
        // another worker's server. The pool has more threads than the eth API has blocking-IO
        // permits, so permit holders never hold all of them while they wait for nested blocking
        // work. Every other task keeps its spawner: TN's for the modules, the env's non-critical
        // one for the eth API.
        let blocking_pool = RpcBlockingPool::new(eth_config.max_blocking_io_requests)?;
        let rpc_executor = blocking_pool.spawner(self.inner.task_spawner.clone());
        let rpc_builder = RpcModuleBuilder::default()
            .with_provider(self.inner.blockchain_provider.clone())
            .with_pool(transaction_pool.clone())
            .with_network(network.clone())
            .with_executor(Box::new(rpc_executor))
            .with_evm_config(self.inner.evm_config.clone())
            .with_consensus(tn_execution.clone());

        let modules_config = self.node_config().rpc.transport_rpc_module_config();
        // Reth fills an enabled IPC transport with `default_ipc_modules()` (every
        // `RethRpcModule` variant, admin and txpool included) and no CLI flag narrows it,
        // so the allowlist that validates `--http.api`/`--ws.api` never sees the IPC slot.
        // Rewrite the slot with the validated set (see `RethConfig::ipc_modules`).
        let ipc_enabled = modules_config.ipc().is_some();
        let modules_config = if ipc_enabled {
            modules_config.with_ipc(crate::RethConfig::ipc_modules())
        } else {
            modules_config
        };
        // Reth's eth tasks run on the env's task manager, not on reth's default
        // `TokioTaskExecutor`: the state cache and the fee-history task (which follows the
        // canonical-state stream, open for the env's whole life) hold the provider, so untracked
        // they would keep the database open after the node's tasks shut down. Reth spawns the
        // cache as a critical task; here they are tracked as non-critical ones: they only serve
        // RPC, and a panic in one leaves the RPC cache dead with the node running, as on reth's
        // own executor, instead of ending the validator. Their blocking work (cache misses, calls,
        // traces) runs on this server's pool, as the modules' does.
        let rpc_tasks = blocking_pool.spawner(self.inner.task_spawner.non_critical());
        let eth_cache = EthStateCache::spawn_with(
            self.inner.blockchain_provider.clone(),
            eth_config.cache,
            rpc_tasks.clone(),
        );
        let eth_api = apply_eth_config(
            EthApi::builder(
                self.inner.blockchain_provider.clone(),
                transaction_pool,
                network,
                self.inner.evm_config.clone(),
            ),
            eth_config,
        )
        .task_spawner(rpc_tasks)
        .eth_cache(eth_cache)
        .build();

        let engine_events = reth_tokio_util::EventSender::default();
        // Correct `eth_feeHistory`'s next-block base-fee entry: reth predicts it with
        // Ethereum's EIP-1559 schedule, and TN prices the next block from the epoch fee
        // schedule instead (issue #1231).
        let fee_history =
            FeeHistoryWithEpochBaseFee::new(eth_api.clone(), self.clone(), base_fee.clone());
        // Fill `eth_fillTransaction`'s missing fee fields from the worker's epoch fee
        // before delegating: reth's default fills them from the same oracle and header
        // sources #1305 removed from the quote methods (issue #1313).
        let fill_transaction =
            FillTransactionWithEpochBaseFee::new(eth_api.clone(), base_fee.clone());
        // Quote `eth_gasPrice` / `eth_maxPriorityFeePerGas` from the worker's epoch fee:
        // reth's tip-sampling oracle cannot reach TN's fee level, and a client bump loop
        // drove its answer to the 500-gwei clamp on adiri (issue #1305).
        let gas_price = GasPriceWithEpochBaseFee::new(base_fee.clone());
        // Simulations use the same epoch fee as quotes and pool admission (#1348).
        let pending_block = self.node_config().rpc.rpc_pending_block;
        let simulation =
            SimulationWithEpochBaseFee::new(eth_api.clone(), base_fee.clone(), pending_block);
        // Guard the eth submission methods with the operator's `--rpc.txfeecap` (issue
        // #1160). Reth's pool validator only checks the cap for local-treated
        // transactions, and raw RPC submissions are External, so the guard runs at the
        // RPC boundary and then delegates to these same reth handlers. The same guard checks
        // worker admission, live worker membership, and live node mode before decoding. A
        // `--forward-txs` node enforces the same cap and then relays to its validators
        // instead of touching its own pool (unless `--forward-txs-mirror` copies an accepted
        // transaction into it); every worker's server shares the one forwarder.
        let tx_fee_cap = TxFeeCapWei::new(self.node_config().rpc.rpc_tx_fee_cap);
        let submission: Methods = match &self.inner.tx_forwarder {
            Some(forwarder) => {
                EthSubmitForwarded::new(eth_api.clone(), forwarder.clone(), tx_fee_cap, mirror)
                    .into_rpc()
                    .into()
            }
            None => EthSubmitWithCap::new(
                eth_api.clone(),
                tx_fee_cap,
                admission,
                base_fee.clone(),
                node_mode,
            )
            .into_rpc()
            .into(),
        };
        // Use one registry so the replacement debug and trace handlers share reth's
        // concurrency guard with the other tracing endpoints. Delegate through reth's handlers.
        let mut registry = rpc_builder.into_registry(
            modules_config.config().cloned().unwrap_or_default(),
            eth_api,
            engine_events,
        );
        let bundle = BundleWithEpochBaseFee::new(registry.bundle_api(), base_fee.clone());
        // one debug handler for both replacements: building one spawns a bad-block listener
        let debug_api = registry.debug_api();
        let witness = ExecutionWitnessGuard::new(debug_api.clone());
        let debug =
            DebugSimulationWithEpochBaseFee::new(debug_api, base_fee.clone(), pending_block);
        let trace = TraceSimulationWithEpochBaseFee::new(registry.trace_api(), base_fee);
        let mut server = registry.create_transport_rpc_modules(modules_config);
        // `tn` is selected like reth's modules; it is in the default set and always on IPC.
        if let Err(e) = server.merge_if_module_configured(crate::cli::tn_module(), other) {
            tracing::error!(target: "tn::execution", "Error merging TN rpc module: {e:?}");
        }
        // Replace `eth_feeHistory` on every transport that exposes the eth namespace. A
        // transport without the namespace serves no fee-history method to correct.
        server.add_or_replace_if_module_configured(RethRpcModule::Eth, fee_history.into_rpc())?;
        // Replace `eth_sendRawTransaction` / `eth_sendRawTransactionSync` on every
        // transport that exposes the eth namespace. A transport without the namespace
        // serves no submission methods, so it needs no guard.
        server.add_or_replace_if_module_configured(RethRpcModule::Eth, submission)?;
        // Replace `eth_gasPrice` / `eth_maxPriorityFeePerGas` on every transport that
        // exposes the eth namespace. A transport without the namespace serves no
        // gas-price oracle methods to replace.
        server.add_or_replace_if_module_configured(RethRpcModule::Eth, gas_price.into_rpc())?;
        // Replace `eth_fillTransaction` on every transport that exposes the eth
        // namespace. A transport without the namespace serves no fill method to
        // correct.
        server
            .add_or_replace_if_module_configured(RethRpcModule::Eth, fill_transaction.into_rpc())?;
        server.add_or_replace_if_module_configured(RethRpcModule::Eth, simulation.into_rpc())?;
        server.add_or_replace_if_module_configured(RethRpcModule::Eth, bundle.into_rpc())?;
        server.add_or_replace_if_module_configured(RethRpcModule::Debug, debug.into_rpc())?;
        // Refuse the execution witness of an epoch-closing block (#1589).
        server.add_or_replace_if_module_configured(RethRpcModule::Debug, witness.into_rpc())?;
        server.add_or_replace_if_module_configured(RethRpcModule::Trace, trace.into_rpc())?;
        for method in UNSUPPORTED_DEBUG_METHODS {
            server.remove_method_from_configured(method);
        }
        // Reth builds each namespace's handler once per registry, so the `rpc_modules` handler
        // built for the first transport listed that transport's selection on all of them (#1588).
        // Each transport that selects `rpc` gets one built from its own selection.
        let http_rpc_modules = server.module_config().http().and_then(rpc_modules_for);
        let ws_rpc_modules = server.module_config().ws().and_then(rpc_modules_for);
        let ipc_rpc_modules = server.module_config().ipc().and_then(rpc_modules_for);
        if let Some(methods) = http_rpc_modules {
            server.add_or_replace_http(methods)?;
        }
        if let Some(methods) = ws_rpc_modules {
            server.add_or_replace_ws(methods)?;
        }
        if let Some(methods) = ipc_rpc_modules {
            server.add_or_replace_ipc(methods)?;
        }

        Ok(server)
    }

    /// Start running the RPC server for one worker.
    ///
    /// The server config comes from [`worker_rpc_server_args`], not from the shared
    /// `NodeConfig.rpc` directly, so every worker in the process binds distinct
    /// http/ws ports and a distinct IPC path (issue #1287). The endpoints the OS
    /// actually resolved are logged per worker at `info!`.
    pub async fn start_rpc(
        &self,
        server: &RpcServer,
        worker_id: WorkerId,
    ) -> TnRethResult<RpcServerHandle> {
        let args = worker_rpc_server_args(&self.node_config().rpc, worker_id)?;
        if !args.ipcdisable && ipc_socket_is_live(&args.ipcpath).await {
            return Err(TnRethError::IpcSocketInUse { path: args.ipcpath });
        }
        let server_config = args.rpc_server_config();
        let handle = server_config.start(server).await?;
        tracing::info!(
            target: "tn::execution",
            worker_id,
            http = ?handle.http_local_addr(),
            ws = ?handle.ws_local_addr(),
            ipc = ?handle.ipc_endpoint(),
            "worker rpc endpoints resolved"
        );
        Ok(handle)
    }
}

/// The `debug_*` methods reth registers that do nothing on TN: 41 stubs that accept their
/// parameters and report success, and `debug_getBlockAccessList` and `debug_traceChain`, which
/// answer `unimplemented`. The node removes them so they answer "Method not found" (#1591): a
/// client that calls `debug_setHead` must not read `null` as a rewound head.
pub(crate) const UNSUPPORTED_DEBUG_METHODS: [&str; 43] = [
    "debug_accountRange",
    "debug_backtraceAt",
    "debug_blockProfile",
    "debug_chaindbCompact",
    "debug_chaindbProperty",
    "debug_cpuProfile",
    "debug_dbAncient",
    "debug_dbAncients",
    "debug_dumpBlock",
    "debug_freeOSMemory",
    "debug_freezeClient",
    "debug_gcStats",
    "debug_getAccessibleState",
    "debug_getBlockAccessList",
    "debug_getModifiedAccountsByHash",
    "debug_getModifiedAccountsByNumber",
    "debug_goTrace",
    "debug_intermediateRoots",
    "debug_memStats",
    "debug_mutexProfile",
    "debug_preimage",
    "debug_printBlock",
    "debug_seedHash",
    "debug_setBlockProfileRate",
    "debug_setGCPercent",
    "debug_setHead",
    "debug_setMutexProfileFraction",
    "debug_setTrieFlushInterval",
    "debug_stacks",
    "debug_standardTraceBadBlockToFile",
    "debug_standardTraceBlockToFile",
    "debug_startCPUProfile",
    "debug_startGoTrace",
    "debug_stopCPUProfile",
    "debug_stopGoTrace",
    "debug_storageRangeAt",
    "debug_traceBadBlock",
    "debug_traceChain",
    "debug_verbosity",
    "debug_vmodule",
    "debug_writeBlockProfile",
    "debug_writeMemProfile",
    "debug_writeMutexProfile",
];

/// The `rpc_modules` handler for a transport whose selection includes `rpc`: it lists that
/// selection, each namespace at version "1.0", as reth's own handler does.
fn rpc_modules_for(selection: &RpcModuleSelection) -> Option<Methods> {
    selection.contains(&RethRpcModule::Rpc).then(|| {
        RPCApi::new(
            selection
                .iter_selection()
                .map(|module| (module.to_string(), "1.0".to_string()))
                .collect(),
        )
        .into_rpc()
        .into()
    })
}

#[cfg(test)]
mod tests {
    mod namespaces;
    mod simulation;
    mod witness;

    use super::*;
    use crate::{
        init_reth_defaults, rpc_server_args::RpcServerArgs as TnRpcServerArgs,
        test_utils::TransactionFactory, RethChainSpec,
    };
    use alloy::{primitives::U64, rpc::types::FeeHistory};
    use jsonrpsee::{rpc_params, RpcModule};
    use reth_network_api::noop::NoopNetwork;
    use reth_node_core::args::RpcStateCacheArgs;
    use reth_rpc_eth_types::{
        builder::config::PendingBlockKind, EthStateCacheConfig, FeeHistoryCacheConfig,
        ForwardConfig, GasPriceOracleConfig,
    };
    use reth_transaction_pool::noop::NoopTransactionPool;
    use std::sync::Arc;
    use tempfile::TempDir;
    use tn_types::{
        gas_accumulator::{BaseFeeContainer, GasAccumulator},
        test_genesis, test_genesis_at, Address, Bytes, Decodable2718 as _, Encodable2718 as _,
        TaskManager, TransactionTrait as _, WorkerId, B256, MIN_PROTOCOL_BASE_FEE, U256,
    };
    use url::Url;

    /// The `--rpc.txfeecap` (wei) of the fee-cap tests: 30,000 gas at [`MIN_PROTOCOL_BASE_FEE`].
    ///
    /// A 21,000-gas transfer at the minimum fee costs at most `21_000 * MIN_PROTOCOL_BASE_FEE`
    /// (under the cap); a 1,000,000-gas budget at the minimum fee costs at most
    /// `1_000_000 * MIN_PROTOCOL_BASE_FEE` (over it).
    const TX_FEE_CAP: u128 = 30_000 * MIN_PROTOCOL_BASE_FEE as u128;

    /// Build a temp env with the given `--rpc.txfeecap` value (wei) and return the
    /// built RPC server's methods plus the pool for assertions.
    ///
    /// The returned methods are the production registration: `get_rpc_server` is the
    /// only RPC construction path in the node, so a call through them exercises the
    /// same handler an operator's `eth_sendRawTransaction` request reaches. The
    /// transport selection comes from `rpc_args` (the default serves IPC only).
    /// The mode reader is evaluated on each request rather than at construction.
    fn rpc_methods_with_cap(
        cap_wei: u128,
        rpc_args: reth_node_core::args::RpcServerArgs,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
        node_mode: impl Fn() -> NodeMode + Send + Sync + 'static,
    ) -> (jsonrpsee::Methods, WorkerTxPool, Arc<RethChainSpec>) {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let rpc_args = reth_node_core::args::RpcServerArgs { rpc_tx_fee_cap: cap_wei, ..rpc_args };
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain.clone(),
            tmp_dir.path(),
            task_manager,
            None,
            rpc_args,
        )
        .expect("temp chain env");
        let pool = reth_env.init_txn_pool(BaseFeeContainer::default()).expect("txn pool");
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env
            .get_rpc_server(
                pool.clone(),
                network,
                GasAccumulator::new(1).worker_base_fee(0),
                node_mode,
                RpcModule::new(()),
            )
            .expect("rpc server with fee-cap guard");
        (server.methods_by(|name| name.starts_with("eth_send")), pool, chain)
    }

    /// Build production submission handlers backed by one live worker slot and its retained pool.
    ///
    /// Disable the fee cap to verify that worker removal independently closes admission.
    fn submission_methods_for_worker(
        accumulator: &GasAccumulator,
        worker_id: WorkerId,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> eyre::Result<(Methods, WorkerTxPool, Arc<RethChainSpec>)> {
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain.clone(),
            tmp_dir.path(),
            task_manager,
            None,
            reth_node_core::args::RpcServerArgs { rpc_tx_fee_cap: 0, ..Default::default() },
        )?;
        let pool = reth_env.init_txn_pool(accumulator.base_fee(worker_id))?;
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        reth_env
            .get_rpc_server(
                pool.clone(),
                network,
                accumulator.worker_base_fee(worker_id),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )
            .map(|server| (server.methods_by(|name| name.starts_with("eth_send")), pool, chain))
    }

    /// Shrink closes raw admission before worker deactivation; retained modules reopen on regrow.
    #[tokio::test]
    async fn test_removed_worker_rejects_raw_transaction() -> eyre::Result<()> {
        let removed_dir = TempDir::new()?;
        let active_dir = TempDir::new()?;
        let tasks = TaskManager::default();
        let accumulator = GasAccumulator::new(2);
        let (removed, removed_pool, chain) =
            submission_methods_for_worker(&accumulator, 1, &tasks, &removed_dir)?;
        let (active, active_pool, _) =
            submission_methods_for_worker(&accumulator, 0, &tasks, &active_dir)?;
        let mut factory = TransactionFactory::new();
        let tx = factory.create_eip1559(
            chain,
            Some(21_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let raw = Bytes::from(tx.encoded_2718());

        // Keep the old handlers and pool alive across the boundary, before deactivation runs.
        accumulator.set_num_workers(1);
        let error = removed
            .call::<_, B256>("eth_sendRawTransaction", rpc_params![raw.clone()])
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("removed worker accepted a transaction"))?;
        assert!(error.to_string().contains("worker is no longer active"), "{error}");
        assert!(removed_pool.get(tx.hash()).is_none());
        assert_eq!(removed_pool.pool_size().pending, 0);

        // Worker zero remains usable at the same boundary.
        let accepted: B256 =
            active.call("eth_sendRawTransaction", rpc_params![raw.clone()]).await?;
        assert_eq!(accepted, *tx.hash());
        assert!(active_pool.get(tx.hash()).is_some());

        accumulator.set_num_workers(2);
        let accepted: B256 = removed.call("eth_sendRawTransaction", rpc_params![raw]).await?;
        assert_eq!(accepted, *tx.hash());
        assert!(removed_pool.get(tx.hash()).is_some());
        Ok(())
    }

    /// Sync submission rejects removal before decoding or waiting for a receipt, even with no cap.
    #[tokio::test]
    async fn test_removed_worker_rejects_sync_transaction_before_decoding() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let tasks = TaskManager::default();
        let accumulator = GasAccumulator::new(2);
        let (methods, pool, _) = submission_methods_for_worker(&accumulator, 1, &tasks, &tmp_dir)?;
        accumulator.set_num_workers(1);
        let error = methods
            .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![Bytes::new()])
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("removed worker accepted sync submission"))?;
        assert!(error.to_string().contains("worker is no longer active"), "{error}");
        assert_eq!(pool.pool_size().pending, 0);
        Ok(())
    }

    /// The IPC transport must serve the validated allowlist, not reth's
    /// `default_ipc_modules()` (every module, admin and txpool included), and that set includes
    /// `tn`. The default `rpc_args` serve IPC only, so the methods below are exactly the IPC
    /// registration.
    #[tokio::test]
    async fn test_ipc_transport_serves_only_the_validated_modules() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            &task_manager,
            None,
            reth_node_core::args::RpcServerArgs::default(),
        )
        .expect("temp chain env");
        let pool = reth_env.init_txn_pool(BaseFeeContainer::default()).expect("txn pool");
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env
            .get_rpc_server(
                pool,
                network,
                GasAccumulator::new(1).worker_base_fee(0),
                || NodeMode::CvvActive,
                namespaces::probe_tn(),
            )
            .expect("rpc server");

        let disallowed = server.methods_by(|name| {
            name.starts_with("admin_")
                || name.starts_with("txpool_")
                || name.starts_with("debug_")
                || name.starts_with("trace_")
        });
        assert_eq!(
            disallowed.method_names().count(),
            0,
            "IPC must not serve admin, txpool, debug, or trace methods"
        );
        assert!(
            server.methods_by(|name| name.starts_with("eth_")).method_names().count() > 0,
            "IPC still serves the eth namespace"
        );
        let ipc = server.ipc_methods(|_| true).expect("ipc is enabled by default");
        assert!(ipc.method("tn_probe").is_some(), "IPC serves the tn namespace");
    }

    /// Exercise admission through the registered handler across live mode changes.
    async fn assert_submission_follows_live_mode(method: &str) -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let (node_mode, mode_rx) = tokio::sync::watch::channel(NodeMode::CvvActive);
        // A disabled fee cap must not disable the independent node-mode guard.
        let (methods, pool, chain) = rpc_methods_with_cap(
            0,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
            move || *mode_rx.borrow(),
        );
        let mut factory = TransactionFactory::new();
        let tx = factory.create_eip1559(
            chain.clone(),
            Some(21_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let raw = Bytes::from(tx.encoded_2718());

        node_mode.send_replace(NodeMode::CvvInactive);
        let error = methods
            .call::<_, serde_json::Value>(method, rpc_params![raw.clone()])
            .await
            .err()
            .ok_or_else(|| eyre::eyre!("inactive validator accepted a transaction"))?;
        assert!(error.to_string().contains("validator is inactive"), "unexpected refusal: {error}");
        assert!(pool.get(tx.hash()).is_none(), "refused transaction reached the inactive pool");

        node_mode.send_replace(NodeMode::CvvActive);
        let accepted: B256 = methods.call("eth_sendRawTransaction", rpc_params![raw]).await?;
        assert_eq!(accepted, *tx.hash());
        assert!(pool.get(tx.hash()).is_some(), "rejoined validator did not admit the transaction");

        // Observers keep accepting and forwarding their batches.
        node_mode.send_replace(NodeMode::Observer);
        let observer_tx = factory.create_eip1559(
            chain,
            Some(21_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let accepted: B256 = methods
            .call("eth_sendRawTransaction", rpc_params![Bytes::from(observer_tx.encoded_2718())])
            .await?;
        assert_eq!(accepted, *observer_tx.hash());
        assert!(pool.get(observer_tx.hash()).is_some());
        Ok(())
    }

    /// Raw submissions refuse inactive validators before pool insertion, then recover on rejoin.
    #[tokio::test]
    async fn test_raw_submission_follows_live_node_mode() -> eyre::Result<()> {
        assert_submission_follows_live_mode("eth_sendRawTransaction").await
    }

    /// Synchronous submissions apply the same live admission guard before waiting for a receipt.
    #[tokio::test]
    async fn test_sync_submission_follows_live_node_mode() -> eyre::Result<()> {
        assert_submission_follows_live_mode("eth_sendRawTransactionSync").await
    }

    #[tokio::test]
    async fn test_send_raw_transaction_enforces_fee_cap() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        // Cap `TX_FEE_CAP`: a 21,000-gas transfer at the minimum fee is under it, a
        // 1,000,000-gas budget at the minimum fee is over it.
        let (methods, pool, chain) = rpc_methods_with_cap(
            TX_FEE_CAP,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
            || NodeMode::CvvActive,
        );
        let mut tx_factory = TransactionFactory::new();

        let under_cap = tx_factory.create_eip1559(
            chain.clone(),
            Some(21_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let accepted: B256 = methods
            .call("eth_sendRawTransaction", rpc_params![Bytes::from(under_cap.encoded_2718())])
            .await
            .expect("under-cap transaction is accepted");
        assert_eq!(accepted, *under_cap.hash());
        assert_eq!(pool.pool_size().pending, 1);

        let over_cap = tx_factory.create_eip1559(
            chain,
            Some(1_000_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let over_cap_bytes = Bytes::from(over_cap.encoded_2718());
        let err = methods
            .call::<_, B256>("eth_sendRawTransaction", rpc_params![over_cap_bytes.clone()])
            .await
            .expect_err("over-cap transaction is refused");
        let over_cap_fee = 1_000_000 * u128::from(MIN_PROTOCOL_BASE_FEE);
        assert!(
            err.to_string().contains(&format!(
                "tx fee ({over_cap_fee} wei) exceeds the configured cap ({TX_FEE_CAP} wei)"
            )),
            "unexpected error: {err}"
        );
        // The refused transaction never reaches the pool.
        assert_eq!(pool.pool_size().pending, 1);
        assert!(pool.get(over_cap.hash()).is_none());

        // The sync variant runs the same guard.
        let err = methods
            .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![over_cap_bytes])
            .await
            .expect_err("over-cap transaction is refused on the sync method");
        assert!(err.to_string().contains("exceeds the configured cap"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_send_raw_transaction_zero_cap_disables_check() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let (methods, pool, chain) = rpc_methods_with_cap(
            0,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
            || NodeMode::CvvActive,
        );
        let mut tx_factory = TransactionFactory::new();

        // A 1,000,000-gas budget at the minimum fee, over `TX_FEE_CAP`, sails through a
        // disabled cap.
        let tx = tx_factory.create_eip1559(
            chain,
            Some(1_000_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let accepted: B256 = methods
            .call("eth_sendRawTransaction", rpc_params![Bytes::from(tx.encoded_2718())])
            .await
            .expect("zero cap accepts any fee");
        assert_eq!(accepted, *tx.hash());
        assert_eq!(pool.pool_size().pending, 1);
    }

    #[tokio::test]
    async fn test_http_transport_gets_the_fee_cap_guard() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        // `methods_by` unions transports and keeps the first occurrence, so the
        // IPC-only default above could mask an HTTP registration that missed the
        // guard. Serve HTTP alone (IPC disabled) and check its registration
        // directly: production validators serve the forwarder over HTTP.
        let rpc_args = reth_node_core::args::RpcServerArgs {
            http: true,
            ipcdisable: true,
            ..Default::default()
        };
        let (methods, pool, chain) =
            rpc_methods_with_cap(TX_FEE_CAP, rpc_args, &task_manager, &tmp_dir, || {
                NodeMode::CvvActive
            });
        let mut tx_factory = TransactionFactory::new();

        // Priced at the pool's minimum, so only the cap can refuse it.
        let over_cap = tx_factory.create_eip1559(
            chain,
            Some(1_000_000),
            u128::from(MIN_PROTOCOL_BASE_FEE),
            Some(Address::ZERO),
            U256::from(100),
            Bytes::new(),
        );
        let err = methods
            .call::<_, B256>(
                "eth_sendRawTransaction",
                rpc_params![Bytes::from(over_cap.encoded_2718())],
            )
            .await
            .expect_err("over-cap transaction is refused on the HTTP registration");
        assert!(err.to_string().contains("exceeds the configured cap"), "unexpected error: {err}");
        assert_eq!(pool.pool_size().pending, 0);
    }

    /// Every transport rejects both raw submission methods while its worker is inactive,
    /// before fee-cap decoding or pool insertion, and reuses the same handlers on activation.
    #[tokio::test]
    async fn inactive_worker_submission_gate_covers_every_transport() -> eyre::Result<()> {
        use crate::worker::WorkerRpcState;
        use futures::{StreamExt as _, TryStreamExt as _};

        init_reth_defaults();
        let transports = [
            reth_node_core::args::RpcServerArgs {
                http: true,
                ipcdisable: true,
                ..Default::default()
            },
            reth_node_core::args::RpcServerArgs {
                ws: true,
                ipcdisable: true,
                ..Default::default()
            },
            reth_node_core::args::RpcServerArgs::default(),
        ];
        futures::stream::iter(transports)
            .then(|rpc_args| async move {
                let temp = TempDir::new()?;
                let tasks = TaskManager::default();
                let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
                let env = RethEnv::new_for_temp_chain_with_rpc_args(
                    chain.clone(),
                    temp.path(),
                    &tasks,
                    None,
                    reth_node_core::args::RpcServerArgs { rpc_tx_fee_cap: TX_FEE_CAP, ..rpc_args },
                )?;
                let pool = env.init_txn_pool(BaseFeeContainer::default())?;
                let network = WorkerNetwork::new_for_test(env.chainspec());
                let admission = network.rpc_admission();
                // An active validator isolates the worker-admission gate from the
                // node-mode gate (#1514), so the expected message is the worker's.
                let server = env.get_rpc_server(
                    pool.clone(),
                    network,
                    GasAccumulator::new(1).worker_base_fee(0),
                    || NodeMode::CvvActive,
                    RpcModule::new(()),
                )?;
                let methods = server.methods_by(|name| name.starts_with("eth_send"));
                let mut factory = TransactionFactory::new();
                let transaction = factory.create_eip1559(
                    chain,
                    Some(21_000),
                    u128::from(MIN_PROTOCOL_BASE_FEE),
                    Some(Address::ZERO),
                    U256::from(100),
                    Bytes::new(),
                );
                let raw = Bytes::from(transaction.encoded_2718());
                admission.set_state(WorkerRpcState::Inactive);
                let error = methods
                    .call::<_, B256>("eth_sendRawTransaction", rpc_params![raw.clone()])
                    .await
                    .err()
                    .ok_or_else(|| eyre::eyre!("inactive worker accepted a valid transaction"))?;
                assert!(error.to_string().contains("worker is inactive"), "{error}");
                assert_eq!(pool.pool_size().pending, 0);
                assert!(pool.get(transaction.hash()).is_none());
                // Invalid bytes must reach admission first on the sync variant, too. This
                // avoids waiting for a receipt if a mutation removes that method's gate.
                let error = methods
                    .call::<_, serde_json::Value>(
                        "eth_sendRawTransactionSync",
                        rpc_params![Bytes::new()],
                    )
                    .await
                    .err()
                    .ok_or_else(|| eyre::eyre!("inactive sync submission was accepted"))?;
                assert!(error.to_string().contains("worker is inactive"), "{error}");
                assert_eq!(pool.pool_size().pending, 0);
                admission.set_state(WorkerRpcState::Active);
                let accepted: B256 =
                    methods.call("eth_sendRawTransaction", rpc_params![raw]).await?;
                assert_eq!(accepted, *transaction.hash());
                assert_eq!(pool.pool_size().pending, 1);
                Ok::<_, eyre::Report>(())
            })
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }

    /// Return the production-registered simulation and fill methods with independently chosen epoch
    /// and header fees. Callers seed reth's defaults before constructing `rpc_args`.
    ///
    /// Also returns the chain spec the environment was built from, so callers can address genesis
    /// by the hash the node actually has: a second `test_genesis()` call would be stamped with a
    /// different second and hash to a block the node does not know.
    fn epoch_fee_methods(
        epoch_fee: u64,
        header_fee: u64,
        rpc_args: reth_node_core::args::RpcServerArgs,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> eyre::Result<(Methods, Arc<RethChainSpec>)> {
        // Pin the timestamp so independent historical hash lookups use the same genesis.
        let mut genesis = test_genesis_at(0);
        genesis.base_fee_per_gas = Some(u128::from(header_fee));
        epoch_fee_methods_from_genesis(epoch_fee, genesis, rpc_args, task_manager, tmp_dir)
    }

    /// Build production RPC methods over a genesis that can contain simulation probe code.
    fn epoch_fee_methods_from_genesis(
        epoch_fee: u64,
        genesis: alloy::genesis::Genesis,
        rpc_args: reth_node_core::args::RpcServerArgs,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> eyre::Result<(Methods, Arc<RethChainSpec>)> {
        use reth_provider::CanonChainTracker as _;

        let chain: Arc<RethChainSpec> = Arc::new(genesis.into());
        let genesis_header = reth_primitives_traits::SealedHeader::new(
            chain.genesis_header().clone(),
            chain.genesis_hash(),
        );
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain.clone(),
            tmp_dir.path(),
            task_manager,
            None,
            rpc_args,
        )?;
        // Finality tags resolve to genesis, so historical requests exercise header fees.
        reth_env.blockchain_provider().set_safe(genesis_header.clone());
        reth_env.blockchain_provider().set_finalized(genesis_header);
        // One accumulator feeds the pool's container and the RPC server's handle, as in
        // production (#1262, #1282).
        let accumulator = GasAccumulator::new(1);
        accumulator.base_fee(0).set_base_fee(epoch_fee);
        let pool = reth_env.init_txn_pool(accumulator.base_fee(0))?;
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let methods = reth_env
            .get_rpc_server(
                pool,
                network,
                accumulator.worker_base_fee(0),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )?
            .methods_by(|name| {
                matches!(
                    name,
                    "eth_call"
                        | "eth_estimateGas"
                        | "eth_createAccessList"
                        | "eth_fillTransaction"
                        | "eth_callMany"
                        | "eth_simulateV1"
                        | "eth_callBundle"
                        | "debug_traceCall"
                        | "debug_traceCallMany"
                        | "trace_call"
                        | "trace_callMany"
                        | "trace_rawTransaction"
                )
            });
        Ok((methods, chain))
    }

    /// Check that a transfer's gas, chain ID, and fees agree with its raw encoding.
    fn assert_filled_transfer(
        filled: serde_json::Value,
        fee_cap: u128,
        tip: u128,
    ) -> eyre::Result<()> {
        assert_eq!(filled.pointer("/tx/gas"), Some(&serde_json::json!("0x5208")));
        assert_eq!(filled.pointer("/tx/chainId"), Some(&serde_json::json!("0x7e1")));
        assert_eq!(
            filled.pointer("/tx/maxPriorityFeePerGas"),
            Some(&serde_json::json!(format!("{tip:#x}")))
        );
        assert_eq!(
            filled.pointer("/tx/maxFeePerGas"),
            Some(&serde_json::json!(format!("{fee_cap:#x}")))
        );
        let raw: Bytes = serde_json::from_value(filled.get("raw").cloned().unwrap_or_default())?;
        let decoded = tn_types::TransactionSigned::decode_2718_exact(raw.as_ref())?;
        assert_eq!(decoded.gas_limit(), 21_000);
        assert_eq!(decoded.chain_id(), Some(2017));
        assert_eq!(decoded.max_priority_fee_per_gas(), Some(tip));
        assert_eq!(decoded.max_fee_per_gas(), fee_cap);
        Ok(())
    }

    /// `eth_fillTransaction` fills a zero tip and twice the worker's epoch base fee
    /// into both `tx` and `raw`. An explicit client tip survives and raises the cap.
    #[tokio::test]
    async fn test_fill_transaction_prices_from_the_epoch_base_fee() -> eyre::Result<()> {
        // Seed process-global RPC defaults before `RpcServerArgs::default()` (#1165).
        init_reth_defaults();
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        // The header differs, so a matching fill proves the container is the source. The
        // epoch fee is above the floor, so the fill does not lift it.
        let epoch_fee = MIN_PROTOCOL_BASE_FEE + 12_345;
        let (methods, _) = epoch_fee_methods(
            epoch_fee,
            MIN_PROTOCOL_BASE_FEE,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
        )?;
        let bare = alloy::rpc::types::TransactionRequest {
            from: Some(TransactionFactory::new().address()),
            to: Some(Address::ZERO.into()),
            value: Some(U256::from(100)),
            ..Default::default()
        };
        let filled: serde_json::Value =
            methods.call("eth_fillTransaction", rpc_params![bare.clone()]).await?;
        assert_filled_transfer(filled, 2 * u128::from(epoch_fee), 0)?;

        let with_tip =
            alloy::rpc::types::TransactionRequest { max_priority_fee_per_gas: Some(5), ..bare };
        let filled = methods.call("eth_fillTransaction", rpc_params![with_tip]).await?;
        assert_filled_transfer(filled, 2 * u128::from(epoch_fee) + 5, 5)
    }

    /// An unpriced, zero-value request from an unfunded account must estimate gas
    /// before fee defaults would enable reth's caller-balance gas allowance cap.
    #[tokio::test]
    async fn test_fill_transaction_estimates_unfunded_unpriced_request() -> eyre::Result<()> {
        init_reth_defaults();
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let (methods, _) = epoch_fee_methods(
            MIN_PROTOCOL_BASE_FEE,
            MIN_PROTOCOL_BASE_FEE,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
        )?;
        let request = alloy::rpc::types::TransactionRequest {
            from: Some(Address::repeat_byte(0x42)),
            to: Some(Address::ZERO.into()),
            // Reth replaces a client chain ID before estimating the missing gas.
            chain_id: Some(1),
            ..Default::default()
        };
        let filled = methods.call("eth_fillTransaction", rpc_params![request]).await?;
        assert_filled_transfer(filled, 2 * u128::from(MIN_PROTOCOL_BASE_FEE), 0)
    }

    /// An unpriced request must estimate successfully when the pending header's fee
    /// exceeds the current epoch fee, as it can after a downward epoch adjustment.
    #[tokio::test]
    async fn test_fill_transaction_estimates_below_pending_header_fee() -> eyre::Result<()> {
        init_reth_defaults();
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        // The header fee stays above the filled cap (twice the epoch fee) even after an
        // EIP-1559 step down, so estimating with the filled fees would be refused.
        let (methods, _) = epoch_fee_methods(
            MIN_PROTOCOL_BASE_FEE,
            MIN_PROTOCOL_BASE_FEE * 100,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
        )?;
        let request = alloy::rpc::types::TransactionRequest {
            from: Some(TransactionFactory::new().address()),
            to: Some(Address::ZERO.into()),
            value: Some(U256::from(100)),
            ..Default::default()
        };
        let filled = methods.call("eth_fillTransaction", rpc_params![request]).await?;
        assert_filled_transfer(filled, 2 * u128::from(MIN_PROTOCOL_BASE_FEE), 0)
    }

    /// HTTP alone must serve the fill override: `methods_by` unions transports, so
    /// leaving IPC enabled could hide an HTTP registration that omitted it.
    #[tokio::test]
    async fn test_http_transport_gets_the_fill_transaction_override() -> eyre::Result<()> {
        init_reth_defaults();
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let rpc_args = reth_node_core::args::RpcServerArgs {
            http: true,
            ipcdisable: true,
            ..Default::default()
        };
        let epoch_fee = MIN_PROTOCOL_BASE_FEE + 12_345;
        let (methods, _) =
            epoch_fee_methods(epoch_fee, MIN_PROTOCOL_BASE_FEE, rpc_args, &task_manager, &tmp_dir)?;
        let request = alloy::rpc::types::TransactionRequest {
            from: Some(TransactionFactory::new().address()),
            to: Some(Address::ZERO.into()),
            value: Some(U256::from(100)),
            ..Default::default()
        };
        let filled = methods.call("eth_fillTransaction", rpc_params![request]).await?;
        assert_filled_transfer(filled, 2 * u128::from(epoch_fee), 0)
    }

    /// Every applied [`EthConfig`] value reaches the [`EthApiBuilder`]: build a builder over
    /// a temp env, apply a config whose asserted fields all differ from the defaults, and
    /// read each value back through the builder's getters.
    ///
    /// Regression guard for #1156, where `get_rpc_server` built the `EthApi` with reth's
    /// defaults. `max_blocking_io_requests`, `send_raw_transaction_sync_timeout`,
    /// `evm_memory_limit`, and `force_blob_sidecar_upcasting` have no builder getter, so
    /// only their setter calls in [`apply_eth_config`] cover them.
    #[tokio::test]
    async fn test_apply_eth_config_overrides_every_builder_default() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain(chain, tmp_dir.path(), &task_manager, None)?;

        let config = EthConfig {
            fee_history_cache: FeeHistoryCacheConfig { max_blocks: 5, resolution: 9 },
            raw_tx_forwarder: ForwardConfig {
                tx_forwarder: Some(Url::parse("http://127.0.0.1:8555/")?),
            },
            ..EthConfig::default()
                .rpc_gas_cap(12_345_678)
                .rpc_max_simulate_blocks(42)
                .eth_proof_window(99)
                .proof_permits(7)
                .max_batch_size(13)
                .pending_block_kind(PendingBlockKind::None)
                .state_cache(EthStateCacheConfig {
                    max_blocks: 11,
                    max_receipts: 12,
                    max_headers: 13,
                    max_concurrent_db_requests: 14,
                    max_cached_tx_hashes: 15,
                })
                .gpo_config(GasPriceOracleConfig {
                    blocks: 3,
                    percentile: 77,
                    ..Default::default()
                })
        };

        let builder = apply_eth_config(
            EthApiBuilder::new(
                reth_env.blockchain_provider().clone(),
                NoopTransactionPool::default(),
                NoopNetwork::default(),
                reth_env.evm_config().clone(),
            ),
            config.clone(),
        );

        assert_eq!(builder.get_gas_cap().0, config.rpc_gas_cap);
        assert_eq!(builder.get_max_simulate_blocks(), config.rpc_max_simulate_blocks);
        assert_eq!(builder.get_eth_proof_window(), config.eth_proof_window);
        assert_eq!(*builder.get_eth_state_cache_config(), config.cache);
        assert_eq!(*builder.get_fee_history_cache_config(), config.fee_history_cache);
        assert_eq!(builder.get_proof_permits(), config.proof_permits);
        assert_eq!(*builder.get_gas_oracle_config(), config.gas_oracle);
        assert_eq!(builder.get_max_batch_size(), config.max_batch_size);
        assert_eq!(builder.get_pending_block_kind(), config.pending_block_kind);
        assert_eq!(*builder.get_raw_tx_forwarder(), config.raw_tx_forwarder);

        Ok(())
    }

    /// The stock `eth_syncing` handler answers from the worker shim's sync flag
    /// (issue #1231).
    ///
    /// The call goes through `get_rpc_server`'s production registration, so this exercises
    /// the same handler an operator's `eth_syncing` request reaches. `SyncStatus::None`
    /// serializes as `false`; a syncing node answers a sync-progress object.
    /// A fresh worker reports startup synchronization until the first caught-up update,
    /// and reports syncing again if it later falls behind.
    #[tokio::test]
    async fn test_eth_syncing_answers_from_worker_shim_flag() -> eyre::Result<()> {
        let tmp_dir = TempDir::new()?;
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        // `new_for_temp_chain` disables every RPC transport (issue #1165), which would
        // register no eth methods at all; inject reth's default args (IPC module set) so
        // the production registration is what answers.
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            &task_manager,
            None,
            reth_node_core::args::RpcServerArgs::default(),
        )?;
        // One accumulator feeds the pool's container and the RPC server's handle, as in
        // production (#1262, #1282).
        let accumulator = GasAccumulator::new(1);
        let pool = reth_env.init_txn_pool(accumulator.base_fee(0))?;
        let network = crate::worker::WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env.get_rpc_server(
            pool,
            network.clone(),
            accumulator.worker_base_fee(0),
            || NodeMode::CvvActive,
            RpcModule::new(()),
        )?;
        let methods = server.methods_by(|name| name == "eth_syncing");

        let syncing: serde_json::Value = methods.call("eth_syncing", rpc_params![]).await?;
        assert!(syncing.is_object(), "syncing answer is a sync-progress object: {syncing}");
        assert!(syncing.get("currentBlock").is_some(), "sync object names currentBlock");
        assert_eq!(syncing.get("currentBlock"), syncing.get("highestBlock"));

        network.set_syncing(false);
        let caught_up: serde_json::Value = methods.call("eth_syncing", rpc_params![]).await?;
        assert_eq!(caught_up, serde_json::Value::Bool(false));

        network.set_syncing(true);
        let syncing_again: serde_json::Value = methods.call("eth_syncing", rpc_params![]).await?;
        assert_eq!(syncing_again, syncing);

        Ok(())
    }

    /// The TN CLI eth flags survive the TN-args-to-reth-args conversion and land in the
    /// [`EthConfig`] that [`RethEnv::get_rpc_server`] hands to [`apply_eth_config`].
    ///
    /// The pending-block assert also pins TN's `none` default against reth's `full`
    /// (issue #1231): only the conversion carrying TN's field can produce `None` here.
    #[test]
    fn test_tn_rpc_args_reach_eth_config() {
        let args = TnRpcServerArgs {
            rpc_gas_cap: 100_000_000,
            rpc_max_simulate_blocks: 42,
            rpc_eth_proof_window: 99,
            rpc_proof_permits: 7,
            rpc_state_cache: RpcStateCacheArgs { max_blocks: 11, ..Default::default() },
            ..Default::default()
        };
        let config = reth_node_core::args::RpcServerArgs::from(args).eth_config();

        assert_eq!(config.rpc_gas_cap, 100_000_000);
        assert_eq!(config.rpc_max_simulate_blocks, 42);
        assert_eq!(config.eth_proof_window, 99);
        assert_eq!(config.proof_permits, 7);
        assert_eq!(config.cache.max_blocks, 11);
        assert_eq!(config.pending_block_kind, PendingBlockKind::None);
    }

    /// Build a temp env whose RPC server quotes `worker_id`'s base fee from `accumulator`
    /// and return the production-registered fee-quote intercepts (`eth_feeHistory`,
    /// `eth_blobBaseFee`).
    ///
    /// [`RethEnv::get_rpc_server`] is the only RPC construction path in the node, so a
    /// call through the returned methods exercises the registered handler, not a copy.
    fn fee_history_methods_for_worker(
        accumulator: &GasAccumulator,
        worker_id: WorkerId,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> Methods {
        // Seed reth's process-global RPC defaults before building the args (#1165): a
        // `Default`-constructed `RpcServerArgs` reads them, and the first builder in the
        // test process locks them.
        init_reth_defaults();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            task_manager,
            None,
            reth_node_core::args::RpcServerArgs::default(),
        )
        .expect("temp chain env");
        // One accumulator feeds the pool's container and the RPC server's handle, as in
        // production (#1262, #1282).
        let pool = reth_env.init_txn_pool(accumulator.base_fee(worker_id)).expect("txn pool");
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env
            .get_rpc_server(
                pool,
                network,
                accumulator.worker_base_fee(worker_id),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )
            .expect("rpc server with corrected fee history");
        server.methods_by(|name| name == "eth_feeHistory" || name == "eth_blobBaseFee")
    }

    /// [`fee_history_methods_for_worker`] over a one-worker accumulator holding `epoch_fee`.
    fn fee_history_methods(
        epoch_fee: u64,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> Methods {
        let accumulator = GasAccumulator::new(1);
        accumulator.base_fee(0).set_base_fee(epoch_fee);
        fee_history_methods_for_worker(&accumulator, 0, task_manager, tmp_dir)
    }

    /// The next-block `baseFeePerGas` entry at the tip is the worker's epoch base fee,
    /// not reth's EIP-1559 prediction, and the returned-block entries stay untouched.
    #[tokio::test]
    async fn test_fee_history_next_block_entry_is_epoch_base_fee() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        // A value no EIP-1559 step from the genesis header can produce.
        let epoch_fee = 2_468_013_579_u64;
        let methods = fee_history_methods(epoch_fee, &task_manager, &tmp_dir);

        let history: FeeHistory = methods
            .call("eth_feeHistory", rpc_params![U64::from(1_u64), "latest"])
            .await
            .expect("fee history");

        // One returned block (genesis) plus the predicted next-block entry.
        assert_eq!(history.gas_used_ratio.len(), 1);
        assert_eq!(history.base_fee_per_gas.len(), 2);
        assert_eq!(history.base_fee_per_gas.last().copied(), Some(u128::from(epoch_fee)));
        let genesis_entry = history.base_fee_per_gas.first().copied().expect("genesis entry");
        assert_ne!(genesis_entry, u128::from(epoch_fee), "only the final entry is corrected");
    }

    /// Issue #1282 regression: the tip quote tracks the accumulator across a worker-count
    /// shrink and regrow. The server is built for worker id 1, the count shrinks below it
    /// and grows back (replacing the slot's container), and the next epoch fee lands in the
    /// new container. A pinned `BaseFeeContainer` clone would keep quoting the pre-shrink
    /// fee; the per-query handle reports the live one.
    #[tokio::test]
    async fn test_fee_history_quote_tracks_accumulator_across_shrink_and_regrow() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let accumulator = GasAccumulator::new(2);
        let pre_shrink_fee = 1_111_111_111_u64;
        accumulator.base_fee(1).set_base_fee(pre_shrink_fee);
        let methods = fee_history_methods_for_worker(&accumulator, 1, &task_manager, &tmp_dir);

        accumulator.set_num_workers(1);
        accumulator.set_num_workers(2);
        let live_fee = 2_222_222_222_u64;
        accumulator.base_fee(1).set_base_fee(live_fee);

        let history: FeeHistory = methods
            .call("eth_feeHistory", rpc_params![U64::from(1_u64), "latest"])
            .await
            .expect("fee history");

        assert_eq!(
            history.base_fee_per_gas.last().copied(),
            Some(u128::from(live_fee)),
            "the tip quote must come from the slot the accumulator currently owns",
        );
    }

    /// The `pending` tag takes the same corrected path: reth caps it to `latest`, so the
    /// final entry is the epoch base fee.
    #[tokio::test]
    async fn test_fee_history_pending_tag_gets_the_corrected_entry() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let epoch_fee = 1_357_924_680_u64;
        let methods = fee_history_methods(epoch_fee, &task_manager, &tmp_dir);

        let history: FeeHistory = methods
            .call("eth_feeHistory", rpc_params![U64::from(1_u64), "pending"])
            .await
            .expect("fee history for the pending tag");

        assert_eq!(history.base_fee_per_gas.last().copied(), Some(u128::from(epoch_fee)));
    }

    /// The blob-fee columns are zeroed (#1231 item 3): the stock delegate quotes the
    /// 1-wei EIP-4844 minimum from TN's `excess_blob_gas: 0` headers, and TN's pool
    /// refuses blob transactions at admission (#1159).
    #[tokio::test]
    async fn test_fee_history_blob_columns_are_zero() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let methods = fee_history_methods(1_000, &task_manager, &tmp_dir);

        let history: FeeHistory = methods
            .call("eth_feeHistory", rpc_params![U64::from(1_u64), "latest"])
            .await
            .expect("fee history");

        // Shape parity with the gas columns: one returned block plus the next-block
        // entry. The stock values here are 1 wei, so the zeros are the intercept's.
        assert_eq!(history.base_fee_per_blob_gas, vec![0, 0]);
        assert_eq!(history.blob_gas_used_ratio, vec![0.0]);
    }

    /// `eth_blobBaseFee` answers zero over the production registration (#1231 item 3);
    /// the stock handler would quote 1 wei from the genesis header's zero excess blob
    /// gas.
    #[tokio::test]
    async fn test_blob_base_fee_is_zero() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let methods = fee_history_methods(1_000, &task_manager, &tmp_dir);

        let fee: U256 =
            methods.call("eth_blobBaseFee", rpc_params![]).await.expect("blob base fee");

        assert_eq!(fee, U256::ZERO);
    }

    /// Build a temp env whose worker accumulator holds `epoch_fee` and return
    /// the production-registered gas-price quotes (`eth_gasPrice`,
    /// `eth_maxPriorityFeePerGas`) plus the container for epoch-boundary updates.
    ///
    /// [`RethEnv::get_rpc_server`] is the only RPC construction path in the node, so a
    /// call through the returned methods exercises the registered handler, not a copy.
    fn gas_price_methods(
        epoch_fee: u64,
        rpc_args: reth_node_core::args::RpcServerArgs,
        task_manager: &TaskManager,
        tmp_dir: &TempDir,
    ) -> (Methods, BaseFeeContainer) {
        // Seed reth's process-global RPC defaults before building the args (#1165): a
        // `Default`-constructed `RpcServerArgs` reads them, and the first builder in the
        // test process locks them.
        init_reth_defaults();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            task_manager,
            None,
            rpc_args,
        )
        .expect("temp chain env");
        // One accumulator feeds the pool's container and the RPC server's handle, as in
        // production (#1262, #1282).
        let accumulator = GasAccumulator::new(1);
        let base_fee = accumulator.base_fee(0);
        base_fee.set_base_fee(epoch_fee);
        let pool = reth_env.init_txn_pool(base_fee.clone()).expect("txn pool");
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env
            .get_rpc_server(
                pool,
                network,
                accumulator.worker_base_fee(0),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )
            .expect("rpc server with epoch-fee gas-price quotes");
        (
            server.methods_by(|name| name == "eth_gasPrice" || name == "eth_maxPriorityFeePerGas"),
            base_fee,
        )
    }

    /// `eth_gasPrice` answers the worker's epoch base fee over the production
    /// registration, and tracks a container update: the quote reads the shared
    /// container live, so an epoch-boundary `set_base_fee` reaches the next call
    /// (issue #1305).
    ///
    /// The stock handler would answer `suggest_tip_cap + latest_base_fee` from the
    /// tip-sampling oracle; no oracle path can produce this container value, so
    /// equality proves the override displaced it.
    #[tokio::test]
    async fn test_gas_price_is_epoch_base_fee() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        // A value no oracle fallback (1 gwei, cached last price, 500-gwei clamp) or
        // EIP-1559 step from the genesis header can produce, above the quote's floor.
        let epoch_fee = MIN_PROTOCOL_BASE_FEE + 2_468_013_579;
        let (methods, base_fee) = gas_price_methods(
            epoch_fee,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
        );

        let quote: U256 = methods.call("eth_gasPrice", rpc_params![]).await.expect("gas price");
        assert_eq!(quote, U256::from(epoch_fee));

        // Governance rewrites the worker's fee at an epoch boundary.
        base_fee.set_base_fee(MIN_PROTOCOL_BASE_FEE);
        let updated: U256 = methods
            .call("eth_gasPrice", rpc_params![])
            .await
            .expect("gas price after the epoch update");
        assert_eq!(updated, U256::from(MIN_PROTOCOL_BASE_FEE));
    }

    /// `eth_maxPriorityFeePerGas` answers zero over the production registration
    /// (issue #1305): TN has no fee market for a tip to bid in, and the stock
    /// tip-sampling handler would answer at least the oracle's 1-gwei fallback.
    #[tokio::test]
    async fn test_max_priority_fee_per_gas_is_zero() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let (methods, _base_fee) = gas_price_methods(
            1_000,
            reth_node_core::args::RpcServerArgs::default(),
            &task_manager,
            &tmp_dir,
        );

        let tip: U256 =
            methods.call("eth_maxPriorityFeePerGas", rpc_params![]).await.expect("tip quote");

        assert_eq!(tip, U256::ZERO);
    }

    /// The HTTP registration serves the epoch-fee quotes too (issue #1305).
    ///
    /// `methods_by` unions transports and keeps the first occurrence, so the IPC-only
    /// default above could mask an HTTP registration that missed the override, and
    /// HTTP is the transport public clients actually price against. Serve HTTP alone
    /// (IPC disabled) and check its registration directly.
    #[tokio::test]
    async fn test_http_transport_gets_the_gas_price_quotes() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let epoch_fee = MIN_PROTOCOL_BASE_FEE + 1_122_334_455;
        let rpc_args = reth_node_core::args::RpcServerArgs {
            http: true,
            ipcdisable: true,
            ..Default::default()
        };
        let (methods, _base_fee) = gas_price_methods(epoch_fee, rpc_args, &task_manager, &tmp_dir);

        let quote: U256 = methods
            .call("eth_gasPrice", rpc_params![])
            .await
            .expect("gas price on the HTTP registration");
        assert_eq!(quote, U256::from(epoch_fee));

        let tip: U256 = methods
            .call("eth_maxPriorityFeePerGas", rpc_params![])
            .await
            .expect("tip quote on the HTTP registration");
        assert_eq!(tip, U256::ZERO);
    }

    /// Worker 0 keeps the operator's configured endpoints byte for byte, so
    /// single-worker nodes and existing tooling see no change (#1287).
    #[test]
    fn test_worker_zero_keeps_operator_rpc_endpoints() {
        let base =
            reth_node_core::args::RpcServerArgs { http: true, ws: true, ..Default::default() };
        let derived = worker_rpc_server_args(&base, 0).expect("worker 0 derivation");
        assert_eq!(derived.http_port, base.http_port);
        assert_eq!(derived.ws_port, base.ws_port);
        assert_eq!(derived.ipcpath, base.ipcpath);
    }

    /// Each worker derives distinct http/ws ports and a distinct IPC path from one
    /// operator config; the #1287 regression is every worker binding the same
    /// endpoints.
    #[test]
    fn test_worker_endpoints_are_distinct_per_worker() {
        let base =
            reth_node_core::args::RpcServerArgs { http: true, ws: true, ..Default::default() };
        let worker_one = worker_rpc_server_args(&base, 1).expect("worker 1 derivation");
        let worker_two = worker_rpc_server_args(&base, 2).expect("worker 2 derivation");
        assert_eq!(worker_one.http_port, base.http_port - 200);
        assert_eq!(worker_two.http_port, base.http_port - 400);
        assert_eq!(worker_one.ws_port, base.ws_port + 400);
        assert_eq!(worker_two.ws_port, base.ws_port + 800);
        assert_eq!(worker_one.ipcpath, format!("{}-w1", base.ipcpath));
        assert_eq!(worker_two.ipcpath, format!("{}-w2", base.ipcpath));
    }

    /// With http and ws on one port, worker 0's shared server applies whichever of
    /// `--http.corsdomain` and `--ws.origins` is set to both transports. A worker above 0 gets
    /// separate servers that read only their own flag, so the derivation must carry the list to
    /// each: otherwise its ws server accepts WebSocket upgrades from every origin, or its http
    /// server sends no CORS headers.
    #[test]
    fn test_shared_port_origins_carry_to_shifted_servers() {
        let base = reth_node_core::args::RpcServerArgs {
            http: true,
            ws: true,
            http_port: 8545,
            ws_port: 8545,
            http_corsdomain: Some("https://observer.example".to_string()),
            ws_allowed_origins: None,
            ..Default::default()
        };
        let worker_zero = worker_rpc_server_args(&base, 0).expect("worker 0 derivation");
        assert_eq!(worker_zero.ws_allowed_origins, None, "worker 0 keeps the config");

        let worker_one = worker_rpc_server_args(&base, 1).expect("worker 1 derivation");
        assert_ne!(worker_one.http_port, worker_one.ws_port, "the shift splits the servers");
        assert_eq!(worker_one.ws_allowed_origins.as_deref(), Some("https://observer.example"));
        assert_eq!(worker_one.http_corsdomain, base.http_corsdomain);

        // only `--ws.origins`: the shared server sends CORS headers from it, so the shifted
        // http server must too
        let ws_only = reth_node_core::args::RpcServerArgs {
            http_corsdomain: None,
            ws_allowed_origins: Some("https://ws.example".to_string()),
            ..base.clone()
        };
        let worker_zero = worker_rpc_server_args(&ws_only, 0).expect("worker 0 derivation");
        assert_eq!(worker_zero.http_corsdomain, None, "worker 0 keeps the config");
        let worker_one = worker_rpc_server_args(&ws_only, 1).expect("worker 1 derivation");
        assert_eq!(worker_one.http_corsdomain.as_deref(), Some("https://ws.example"));
        assert_eq!(worker_one.ws_allowed_origins.as_deref(), Some("https://ws.example"));

        // both set: each server keeps its own list (reth refuses a shared port whose lists
        // differ, so worker 0 has already failed if they do)
        let both = reth_node_core::args::RpcServerArgs {
            ws_allowed_origins: Some("https://ws.example".to_string()),
            ..base.clone()
        };
        let worker_one = worker_rpc_server_args(&both, 1).expect("worker 1 derivation");
        assert_eq!(worker_one.ws_allowed_origins.as_deref(), Some("https://ws.example"));
        assert_eq!(worker_one.http_corsdomain.as_deref(), Some("https://observer.example"));

        // separate base ports already give each transport its own server, so nothing is carried
        let separate = reth_node_core::args::RpcServerArgs { ws_port: 8546, ..base };
        let worker_one = worker_rpc_server_args(&separate, 1).expect("worker 1 derivation");
        assert_eq!(worker_one.ws_allowed_origins, None);
        let separate_ws_only = reth_node_core::args::RpcServerArgs { ws_port: 8546, ..ws_only };
        let worker_one = worker_rpc_server_args(&separate_ws_only, 1).expect("worker 1 derivation");
        assert_eq!(worker_one.http_corsdomain, None);
    }

    /// A worker band cannot collide with any `--instance` offset. Instance arithmetic
    /// moves http down by at most 199 and ws up by at most 398 (`instance <= 200` in
    /// reth v1.11.3), and the closest approach between the two schemes is worker 1 of
    /// instance 1 against worker 0 of instance 200: the worker stride clears it on
    /// both transports.
    #[test]
    fn test_worker_bands_clear_the_instance_range() {
        // Instance 1 leaves the defaults unchanged, so `base` is instance 1's config.
        let base =
            reth_node_core::args::RpcServerArgs { http: true, ws: true, ..Default::default() };
        let worker_one = worker_rpc_server_args(&base, 1).expect("worker 1 derivation");
        assert!(
            worker_one.http_port < base.http_port - 199,
            "worker 1 http band must sit below every instance's http port"
        );
        assert!(
            worker_one.ws_port > base.ws_port + 398,
            "worker 1 ws band must sit above every instance's ws port"
        );
    }

    /// An enabled transport whose shifted port leaves the valid range fails startup
    /// loudly instead of wrapping into a port another worker or instance owns.
    #[test]
    fn test_out_of_range_worker_port_is_a_loud_error() {
        let low_http = reth_node_core::args::RpcServerArgs {
            http: true,
            http_port: 100,
            ..Default::default()
        };
        assert!(matches!(
            worker_rpc_server_args(&low_http, 1),
            Err(TnRethError::WorkerRpcPort {
                worker_id: 1,
                transport: "http",
                base: 100,
                offset: 200
            })
        ));

        let high_ws = reth_node_core::args::RpcServerArgs {
            ws: true,
            ws_port: u16::MAX,
            ..Default::default()
        };
        assert!(matches!(
            worker_rpc_server_args(&high_ws, 1),
            Err(TnRethError::WorkerRpcPort {
                worker_id: 1,
                transport: "ws",
                base: u16::MAX,
                offset: 400
            })
        ));
    }

    /// `--with-unused-ports` semantics survive derivation: zero http/ws ports stay
    /// zero (the OS assigns a distinct port per bind) and the flag's one random IPC
    /// path still gets the per-worker suffix (#1287: every worker shared it).
    #[test]
    fn test_zero_ports_stay_os_assigned_and_ipc_still_suffixes() {
        let base = reth_node_core::args::RpcServerArgs {
            http: true,
            ws: true,
            http_port: 0,
            ws_port: 0,
            ..Default::default()
        };
        let derived = worker_rpc_server_args(&base, 3).expect("worker 3 derivation");
        assert_eq!(derived.http_port, 0);
        assert_eq!(derived.ws_port, 0);
        assert_eq!(derived.ipcpath, format!("{}-w3", base.ipcpath));
    }

    /// Inverted transport bases (ws below http on fixed ports) would let one worker's
    /// http band land on another worker's ws band, so the first derived worker fails
    /// loudly at derivation time; worker 0 still binds the operator's ports as
    /// configured, keeping single-worker nodes on inverted bases working.
    #[test]
    fn test_inverted_transport_bases_are_a_loud_error() {
        let base = reth_node_core::args::RpcServerArgs {
            http: true,
            http_port: 8800,
            ws: true,
            ws_port: 8000,
            ..Default::default()
        };
        let worker_zero = worker_rpc_server_args(&base, 0).expect("worker 0 keeps the config");
        assert_eq!(worker_zero.http_port, 8800);
        assert_eq!(worker_zero.ws_port, 8000);
        assert!(matches!(
            worker_rpc_server_args(&base, 1),
            Err(TnRethError::WorkerRpcPortOrder { worker_id: 1, http: 8800, ws: 8000 })
        ));
    }

    /// Equal http/ws bases are reth's shared http+ws server and stay valid: worker 0
    /// keeps the combined endpoint, and derived workers split into bands that cannot
    /// collide (http descends, ws ascends).
    #[test]
    fn test_equal_transport_bases_stay_valid() {
        let base = reth_node_core::args::RpcServerArgs {
            http: true,
            http_port: 9000,
            ws: true,
            ws_port: 9000,
            ..Default::default()
        };
        let worker_one = worker_rpc_server_args(&base, 1).expect("worker 1 derivation");
        assert_eq!(worker_one.http_port, 8800);
        assert_eq!(worker_one.ws_port, 9400);
    }

    /// A derived http port inside the privileged range (below 1024) fails at
    /// derivation time with the worker and offset named, not at bind time with a
    /// bare permission error.
    #[test]
    fn test_http_band_below_the_privileged_floor_is_a_loud_error() {
        let base = reth_node_core::args::RpcServerArgs {
            http: true,
            http_port: 1100,
            ..Default::default()
        };
        assert!(matches!(
            worker_rpc_server_args(&base, 1),
            Err(TnRethError::WorkerRpcPort {
                worker_id: 1,
                transport: "http",
                base: 1100,
                offset: 200
            })
        ));
    }

    /// A disabled transport keeps its configured value even when a shift would leave
    /// the range (it never binds, so it must not fail startup), and a disabled IPC
    /// server keeps its path unsuffixed.
    #[test]
    fn test_disabled_transports_keep_their_configured_values() {
        let base = reth_node_core::args::RpcServerArgs {
            http: false,
            http_port: 100,
            ws: false,
            ws_port: u16::MAX,
            ipcdisable: true,
            ..Default::default()
        };
        let derived = worker_rpc_server_args(&base, 1).expect("worker 1 derivation");
        assert_eq!(derived.http_port, 100);
        assert_eq!(derived.ws_port, u16::MAX);
        assert_eq!(derived.ipcpath, base.ipcpath);
    }

    /// Build and start one worker's RPC server over the env's production registration.
    ///
    /// The pool takes `worker_id`'s container from `accumulator` and the server its per-query
    /// handle, as in production (#1262, #1282).
    #[cfg(unix)]
    async fn start_worker_rpc(
        reth_env: &RethEnv,
        accumulator: &GasAccumulator,
        worker_id: WorkerId,
    ) -> RpcServerHandle {
        let pool = reth_env.init_txn_pool(accumulator.base_fee(worker_id)).expect("txn pool");
        let network = WorkerNetwork::new_for_test(reth_env.chainspec());
        let server = reth_env
            .get_rpc_server(
                pool,
                network,
                accumulator.worker_base_fee(worker_id),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )
            .expect("rpc server");
        reth_env.start_rpc(&server, worker_id).await.expect("rpc server starts")
    }

    /// A listening socket is live; a stale socket file and a missing path are not.
    #[cfg(unix)]
    #[tokio::test]
    async fn ipc_socket_probe_tells_live_from_stale() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let live = tmp_dir.path().join("live.ipc");
        let stale = tmp_dir.path().join("stale.ipc");
        let missing = tmp_dir.path().join("missing.ipc");
        let listener = std::os::unix::net::UnixListener::bind(&live).expect("bind");
        drop(std::os::unix::net::UnixListener::bind(&stale).expect("bind"));

        assert!(ipc_socket_is_live(&live.to_string_lossy()).await);
        assert!(!ipc_socket_is_live(&stale.to_string_lossy()).await);
        assert!(!ipc_socket_is_live(&missing.to_string_lossy()).await);
        drop(listener);
        assert!(!ipc_socket_is_live(&live.to_string_lossy()).await);
    }

    /// How the kernel turns away a connect to a full Unix-socket backlog: Linux fails a
    /// non-blocking connect with `EAGAIN`, macOS and the BSDs refuse it.
    #[cfg(target_os = "linux")]
    const FULL_BACKLOG: std::io::ErrorKind = std::io::ErrorKind::WouldBlock;
    #[cfg(all(unix, not(target_os = "linux")))]
    const FULL_BACKLOG: std::io::ErrorKind = std::io::ErrorKind::ConnectionRefused;

    /// A listener that never accepts, whose backlog fills, still counts as live, and the probe
    /// returns within its timeout instead of blocking the runtime's thread.
    ///
    /// The listener asks for a backlog of one, so a few connects fill it on every platform.
    /// std's `UnixListener::bind` asks for the kernel default instead, which on Linux is
    /// `net.core.somaxconn` (4096 since 5.4): a host whose descriptor limit is lower runs out
    /// of descriptors before that backlog fills, and the probe then reports `EMFILE` as not
    /// live. The refusal kinds prove the backlog filled, so descriptor starvation fails loudly.
    #[cfg(unix)]
    #[tokio::test]
    async fn ipc_socket_probe_counts_a_full_backlog_as_live() {
        use futures::StreamExt as _;
        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("full.ipc");
        let listener = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)
            .expect("socket");
        listener.bind(&socket2::SockAddr::unix(&path).expect("unix address")).expect("bind");
        listener.listen(1).expect("listen");
        // connects that never get accepted: the first ones fill the backlog, the rest are turned
        // away
        let (pending, refused): (Vec<_>, Vec<_>) = futures::stream::iter(0..8)
            .then(|_| tokio::net::UnixStream::connect(&path))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .partition(Result::is_ok);
        let kinds: Vec<_> =
            refused.into_iter().filter_map(Result::err).map(|err| err.kind()).collect();
        assert!(!kinds.is_empty(), "eight connects did not fill a backlog of one");
        assert!(
            kinds.iter().all(|kind| *kind == FULL_BACKLOG),
            "the backlog did not fill: {kinds:?}"
        );

        let started = std::time::Instant::now();
        let live = ipc_socket_is_live(&path.to_string_lossy()).await;
        assert!(started.elapsed() < IPC_PROBE_TIMEOUT * 3, "{:?}", started.elapsed());
        #[cfg(target_os = "linux")]
        assert!(live, "a full backlog is a live listener");
        drop((listener, pending, live));
    }

    /// A second server on a live IPC path is refused before it binds, so a second node
    /// started with the default `--ipcpath` cannot take over the first node's socket.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_start_rpc_refuses_live_ipc_socket() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let ipcpath = tmp_dir.path().join("tn-test.ipc").to_string_lossy().into_owned();
        let rpc_args =
            reth_node_core::args::RpcServerArgs { ipcpath: ipcpath.clone(), ..Default::default() };
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            &task_manager,
            None,
            rpc_args,
        )
        .expect("temp chain env");
        let accumulator = GasAccumulator::new(1);
        let handle = start_worker_rpc(&reth_env, &accumulator, 0).await;
        assert_eq!(handle.ipc_endpoint(), Some(ipcpath.clone()));

        let pool = reth_env.init_txn_pool(accumulator.base_fee(0)).expect("txn pool");
        let server = reth_env
            .get_rpc_server(
                pool,
                WorkerNetwork::new_for_test(reth_env.chainspec()),
                accumulator.worker_base_fee(0),
                || NodeMode::CvvActive,
                RpcModule::new(()),
            )
            .expect("rpc server");
        let err = reth_env.start_rpc(&server, 0).await.expect_err("the socket is live");
        assert!(matches!(&err, TnRethError::IpcSocketInUse { path } if *path == ipcpath), "{err}");
        // the first server still owns its socket
        assert!(ipc_socket_is_live(&ipcpath).await);
    }

    /// Two workers on one `RethEnv` bind two live IPC sockets. Before #1287 both
    /// workers started the same `ipcpath`, and reth unlinks the endpoint path before
    /// it binds, so the second start silently stole worker 0's socket file.
    #[cfg(unix)]
    #[tokio::test]
    async fn test_two_workers_bind_distinct_live_ipc_sockets() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let ipcpath = tmp_dir.path().join("tn-test.ipc").to_string_lossy().into_owned();
        let rpc_args =
            reth_node_core::args::RpcServerArgs { ipcpath: ipcpath.clone(), ..Default::default() };
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            &task_manager,
            None,
            rpc_args,
        )
        .expect("temp chain env");

        // Two slots, so each worker's pool and fee handle resolve their own slot (#1282).
        let accumulator = GasAccumulator::new(2);
        let handle_zero = start_worker_rpc(&reth_env, &accumulator, 0).await;
        let handle_one = start_worker_rpc(&reth_env, &accumulator, 1).await;

        let suffixed = format!("{ipcpath}-w1");
        assert_eq!(handle_zero.ipc_endpoint(), Some(ipcpath.clone()));
        assert_eq!(handle_one.ipc_endpoint(), Some(suffixed.clone()));
        // Both socket files exist after the second start: the derived paths differ,
        // so worker 1's bind unlinked nothing of worker 0's.
        assert!(
            std::path::Path::new(&ipcpath).exists(),
            "worker 0 IPC socket file must survive worker 1's start"
        );
        assert!(std::path::Path::new(&suffixed).exists(), "worker 1 IPC socket file must exist");
    }

    /// Send `eth_subscribe("newPendingTransactions")` on a raw IPC stream and return the error
    /// code of a refusal, `None` when it subscribed.
    #[cfg(unix)]
    async fn subscribe_pending_transactions(
        stream: &mut tokio::io::BufStream<tokio::net::UnixStream>,
        id: usize,
    ) -> Option<i64> {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};
        let request = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "eth_subscribe",
            "params": ["newPendingTransactions"],
        });
        stream.write_all(request.to_string().as_bytes()).await.expect("write request");
        stream.flush().await.expect("flush request");
        let mut line = String::new();
        stream.read_line(&mut line).await.expect("read response");
        let response: serde_json::Value = serde_json::from_str(&line).expect("json response");
        assert_eq!(response["id"], id, "{response}");
        response.get("error").map(|error| error["code"].as_i64().expect("error code"))
    }

    /// With TN's default `--rpc.max-subscriptions-per-connection`, one connection is refused
    /// before it holds every `newPendingTransactions` listener slot of the worker's pool, so
    /// another connection can still subscribe. With reth's default (1,024, the pool's cap) the
    /// first connection took every slot and the second was refused.
    #[cfg(unix)]
    #[tokio::test]
    async fn one_connection_cannot_hold_every_pending_transaction_listener() {
        let tmp_dir = TempDir::new().expect("temp dir");
        let task_manager = TaskManager::default();
        let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
        let ipcpath = tmp_dir.path().join("tn-test.ipc").to_string_lossy().into_owned();
        let rpc_args = TnRpcServerArgs { ipcpath: ipcpath.clone(), ..Default::default() }.into();
        let reth_env = RethEnv::new_for_temp_chain_with_rpc_args(
            chain,
            tmp_dir.path(),
            &task_manager,
            None,
            rpc_args,
        )
        .expect("temp chain env");
        let accumulator = GasAccumulator::new(1);
        let _handle = start_worker_rpc(&reth_env, &accumulator, 0).await;

        let connect = || async {
            tokio::io::BufStream::new(
                tokio::net::UnixStream::connect(&ipcpath).await.expect("ipc connect"),
            )
        };
        let mut first = connect().await;
        let mut held = 0;
        let refusal = loop {
            match subscribe_pending_transactions(&mut first, held).await {
                None => held += 1,
                Some(code) => break code,
            }
            assert!(held <= reth_transaction_pool::MAX_RPC_TX_LISTENERS, "never refused");
        };
        assert_eq!(held, crate::rpc_server_args::RPC_DEFAULT_MAX_SUBS_PER_CONN as usize);
        assert_eq!(refusal, i64::from(jsonrpsee::types::error::TOO_MANY_SUBSCRIPTIONS_CODE));

        let mut second = connect().await;
        assert_eq!(subscribe_pending_transactions(&mut second, 0).await, None);
    }

    mod forward_txs;
}
