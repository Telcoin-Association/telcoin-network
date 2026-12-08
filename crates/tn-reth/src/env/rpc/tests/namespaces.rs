//! Namespace selection, and one call into every servable namespace, through the production RPC
//! registration.
//!
//! Every server here is built from parsed CLI arguments through [`RethConfig::new`], the path an
//! operator's `--http.api`/`--ws.api` takes. A temp-chain env built from hand-made
//! `RpcServerArgs` skips the selection rewrite in `RethConfig::new`, and with it the `tn` entry.

use super::*;
use crate::{
    payload::TNPayload,
    test_utils::{consensus_output_for_tests, execute_payload_and_update_canonical_chain},
    RethCommand, RethConfig,
};
use clap::Parser as _;
use jsonrpsee::MethodsError;
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Stand-in for TN's `tn_*` module, with one method, `tn_probe`, that answers `"ok"`.
///
/// The real module lives in `tn-rpc`, which tn-reth cannot depend on, and its methods need a
/// deployed ConsensusRegistry. Which transports receive the `tn_*` methods is decided by the
/// selection alone, so a probe proves the merge; the real methods are covered end to end.
pub(super) fn probe_tn() -> RpcModule<()> {
    let mut module = RpcModule::new(());
    module.register_method("tn_probe", |_, _, _| "ok").expect("tn_probe registers once");
    module
}

/// A server built from CLI arguments the way the node builds one, with the env it serves.
struct CliServer {
    /// The built transports.
    server: RpcServer,
    /// The temp-chain env behind the server, for mining blocks.
    env: RethEnv,
    /// The chain the env was built from.
    chain: Arc<RethChainSpec>,
}

/// Parse `args` as the node CLI does, resolve them through [`RethConfig::new`], and build the
/// RPC server on a temp chain with [`probe_tn`] in the `tn` slot.
///
/// `with_unused_ports` is set, so every port is 0; the tests call the registered methods
/// directly and never bind a socket.
fn server_from_cli(
    args: &[&str],
    task_manager: &TaskManager,
    tmp_dir: &TempDir,
) -> eyre::Result<CliServer> {
    init_reth_defaults();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let command =
        RethCommand::try_parse_from(std::iter::once("tn-reth").chain(args.iter().copied()))?;
    let config = RethConfig::new(command, None, tmp_dir.path(), true, chain.clone());
    let env = RethEnv::new_for_temp_chain_with_rpc_args(
        chain.clone(),
        tmp_dir.path(),
        task_manager,
        None,
        config.0.rpc,
    )?;
    let pool = env.init_txn_pool(BaseFeeContainer::default())?;
    let network = WorkerNetwork::new_for_test(env.chainspec());
    let server = env.get_rpc_server(
        pool,
        network,
        GasAccumulator::new(1).worker_base_fee(0),
        || NodeMode::CvvActive,
        probe_tn(),
    )?;
    Ok(CliServer { server, env, chain })
}

/// Mine block 1 with a 21,000-gas transfer of 100 wei to `Address::ZERO` and return its hash.
fn mine_transfer(served: &CliServer) -> eyre::Result<B256> {
    let tx = TransactionFactory::new().create_eip1559(
        served.chain.clone(),
        Some(21_000),
        u128::from(MIN_PROTOCOL_BASE_FEE),
        Some(Address::ZERO),
        U256::from(100),
        Bytes::new(),
    );
    let output = consensus_output_for_tests(1, 0, 1, false);
    let payload = TNPayload::new_for_test(served.chain.sealed_genesis_header(), &output);
    execute_payload_and_update_canonical_chain(&served.env, payload, vec![tx.encoded_2718()])?;
    Ok(*tx.hash())
}

/// The namespace names `rpc_modules` reports on `methods`.
async fn rpc_module_names(methods: &Methods) -> eyre::Result<BTreeSet<String>> {
    let modules: BTreeMap<String, String> = methods.call("rpc_modules", rpc_params![]).await?;
    Ok(modules.into_keys().collect())
}

/// The names in `names` as an owned set, for comparing with [`rpc_module_names`].
fn name_set(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| name.to_string()).collect()
}

/// Deserialize `value[key]`, failing with the key and the whole value when it does not fit.
fn field<T: DeserializeOwned>(value: &Value, key: &str) -> eyre::Result<T> {
    serde_json::from_value(value[key].clone())
        .map_err(|e| eyre::eyre!("field `{key}` of {value}: {e}"))
}

/// The JSON-RPC error code and message of a call that must fail.
fn rpc_error<T: std::fmt::Debug>(result: Result<T, MethodsError>) -> eyre::Result<(i32, String)> {
    match result {
        Err(MethodsError::JsonRpc(error)) => Ok((error.code(), error.message().to_string())),
        other => Err(eyre::eyre!("expected a JSON-RPC error, got {other:?}")),
    }
}

/// The length of a JSON array result.
fn array_len(value: &Value) -> eyre::Result<usize> {
    value.as_array().map(Vec::len).ok_or_else(|| eyre::eyre!("expected an array, got {value}"))
}

/// A bare `--http` serves the default set, `tn` included.
#[tokio::test]
async fn tn_namespace_is_served_by_default() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(&["--http", "--ipcdisable"], &task_manager, &tmp_dir)?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");

    assert!(http.method("tn_probe").is_some(), "a bare --http serves the tn namespace");
    assert_eq!(rpc_module_names(&http).await?, name_set(&["eth", "net", "rpc", "tn", "web3"]));
    Ok(())
}

/// An explicit list is literal: without `tn` it serves no `tn_*` method.
#[tokio::test]
async fn explicit_selection_without_tn_serves_no_tn_methods() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "eth,net", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    let tn_methods = served.server.http_methods(|name| name.starts_with("tn_")).expect("http");

    assert_eq!(tn_methods.method_names().count(), 0, "eth,net must serve no tn_* method");
    let http = served.server.http_methods(|_| true).expect("http is enabled");
    assert!(http.method("eth_chainId").is_some(), "the listed eth namespace is still served");
    let (code, message) = rpc_error(http.call::<_, String>("tn_probe", rpc_params![]).await)?;
    assert_eq!((code, message.as_str()), (-32601, "Method not found"));
    Ok(())
}

/// The `tn` selection is resolved per transport, not once for the node.
#[tokio::test]
async fn tn_selection_is_per_transport() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "eth", "--ws", "--ws.api", "eth,tn", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");
    let ws = served.server.ws_methods(|_| true).expect("ws is enabled");

    assert!(http.method("tn_probe").is_none(), "http selected eth only");
    assert!(ws.method("tn_probe").is_some(), "ws selected tn");
    assert!(http.method("eth_chainId").is_some() && ws.method("eth_chainId").is_some());
    Ok(())
}

/// `rpc_modules` answers on each transport with that transport's own selection. Reth builds the
/// handler once, from the first transport's selection, and served it everywhere (#1588).
#[tokio::test]
async fn rpc_modules_lists_each_transports_selection() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    // IPC is left on: it serves the default set
    let served = server_from_cli(
        &["--http", "--http.api", "eth,rpc", "--ws", "--ws.api", "eth,net,rpc,tn"],
        &task_manager,
        &tmp_dir,
    )?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");
    let ws = served.server.ws_methods(|_| true).expect("ws is enabled");
    let ipc = served.server.ipc_methods(|_| true).expect("ipc is enabled");

    assert_eq!(rpc_module_names(&http).await?, name_set(&["eth", "rpc"]));
    assert_eq!(rpc_module_names(&ws).await?, name_set(&["eth", "net", "rpc", "tn"]));
    assert_eq!(rpc_module_names(&ipc).await?, name_set(&["eth", "net", "rpc", "tn", "web3"]));
    Ok(())
}

/// The debug methods that do nothing on TN answer "Method not found", and the served set is
/// pinned, so a reth upgrade that adds a debug method fails here until someone decides whether
/// it does useful work on TN (#1591).
#[tokio::test]
async fn unsupported_debug_methods_are_not_found() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "debug", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");

    for method in UNSUPPORTED_DEBUG_METHODS {
        let (code, message) = rpc_error(http.call::<_, Value>(method, rpc_params![]).await)?;
        assert_eq!((code, message.as_str()), (-32601, "Method not found"), "{method}");
    }
    let served_debug: BTreeSet<&str> =
        http.method_names().filter(|name| name.starts_with("debug_")).collect();
    let expected: BTreeSet<&str> = [
        "debug_chainConfig",
        "debug_codeByHash",
        "debug_dbGet",
        "debug_executionWitness",
        "debug_executionWitnessByBlockHash",
        "debug_getBadBlocks",
        "debug_getRawBlock",
        "debug_getRawHeader",
        "debug_getRawReceipts",
        "debug_getRawTransaction",
        "debug_getRawTransactions",
        "debug_stateRootWithUpdates",
        "debug_traceBlock",
        "debug_traceBlockByHash",
        "debug_traceBlockByNumber",
        "debug_traceCall",
        "debug_traceCallMany",
        "debug_traceTransaction",
    ]
    .into_iter()
    .collect();
    assert_eq!(served_debug, expected);
    let raw_header: Bytes = http.call("debug_getRawHeader", rpc_params!["0x0"]).await?;
    assert!(!raw_header.is_empty(), "a supported debug method still answers");
    Ok(())
}

/// Every namespace an operator can select answers on a chain with one transfer in block 1.
///
/// Block 1 is mined because reth's `debug_traceBlock*` needs the parent's state and fails on
/// genesis, while `trace_block` returns early for a block without transactions.
#[tokio::test]
async fn every_namespace_serves_on_tn() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "eth,net,web3,rpc,tn,debug,trace", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    let hash = mine_transfer(&served)?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");

    // web3, net, rpc and tn: the client version and peer count are the worker's values
    let client_version: String = http.call("web3_clientVersion", rpc_params![]).await?;
    assert_eq!(client_version, "test", "web3_clientVersion is the WorkerNetwork version");
    let sha3: B256 =
        http.call("web3_sha3", rpc_params![Bytes::from_static(b"hello world")]).await?;
    assert_eq!(
        sha3,
        "0x47173285a8d7341e5e972fc677286384f802f8ef42a5ec5f03bbfa254cb01fad".parse::<B256>()?
    );
    let net_version: String = http.call("net_version", rpc_params![]).await?;
    assert_eq!(net_version, served.chain.chain.id().to_string());
    let listening: bool = http.call("net_listening", rpc_params![]).await?;
    assert!(listening);
    let peer_count: U64 = http.call("net_peerCount", rpc_params![]).await?;
    assert_eq!(peer_count, U64::ZERO, "net_peerCount is the worker's peer count");
    assert_eq!(
        rpc_module_names(&http).await?,
        name_set(&["debug", "eth", "net", "rpc", "tn", "trace", "web3"])
    );
    let probe: String = http.call("tn_probe", rpc_params![]).await?;
    assert_eq!(probe, "ok");

    // debug
    let raw_header: Bytes = http.call("debug_getRawHeader", rpc_params!["0x0"]).await?;
    assert!(!raw_header.is_empty());
    let raw_block: Bytes = http.call("debug_getRawBlock", rpc_params!["0x1"]).await?;
    assert!(!raw_block.is_empty());
    let call_frame: Value = http
        .call("debug_traceTransaction", rpc_params![hash, json!({"tracer": "callTracer"})])
        .await?;
    assert_eq!(field::<String>(&call_frame, "type")?, "CALL");
    assert_eq!(field::<Address>(&call_frame, "to")?, Address::ZERO);
    assert_eq!(field::<U256>(&call_frame, "value")?, U256::from(100));
    assert_eq!(field::<U64>(&call_frame, "gasUsed")?, U64::from(21_000));
    let struct_logs: Value =
        http.call("debug_traceTransaction", rpc_params![hash, json!({})]).await?;
    assert!(!field::<bool>(&struct_logs, "failed")?);
    assert_eq!(field::<u64>(&struct_logs, "gas")?, 21_000);
    assert_eq!(field::<Vec<Value>>(&struct_logs, "structLogs")?, Vec::<Value>::new());
    let block_traces: Value = http
        .call("debug_traceBlockByNumber", rpc_params!["0x1", json!({"tracer": "callTracer"})])
        .await?;
    // one entry: the pre-execution system calls are not transactions and are not traced
    assert_eq!(array_len(&block_traces)?, 1, "{block_traces}");
    assert_eq!(field::<B256>(&block_traces[0], "txHash")?, hash);
    // genesis has no parent state to replay on; since TN-0064 (upstream 48df75d88) the lookup
    // answers geth's code and message instead of a missing zero parent hash
    let (code, message) = rpc_error(
        http.call::<_, Value>(
            "debug_traceBlockByNumber",
            rpc_params!["0x0", json!({"tracer": "callTracer"})],
        )
        .await,
    )?;
    assert_eq!(code, -32000, "{message}");
    assert_eq!(message, "genesis is not traceable");

    // trace
    let tx_traces: Value = http.call("trace_transaction", rpc_params![hash]).await?;
    assert_eq!(array_len(&tx_traces)?, 1, "{tx_traces}");
    assert_eq!(field::<String>(&tx_traces[0], "type")?, "call");
    assert_eq!(field::<String>(&tx_traces[0]["action"], "callType")?, "call");
    // exactly the transfer: no system call and no proof-of-work reward trace
    let block_1: Value = http.call("trace_block", rpc_params!["0x1"]).await?;
    assert_eq!(array_len(&block_1)?, 1, "{block_1}");
    assert_eq!(field::<B256>(&block_1[0], "transactionHash")?, hash);
    let block_0: Value = http.call("trace_block", rpc_params!["0x0"]).await?;
    assert_eq!(block_0, json!([]));
    let filtered: Value = http
        .call("trace_filter", rpc_params![json!({"fromBlock": "0x0", "toBlock": "0x1"})])
        .await?;
    assert_eq!(array_len(&filtered)?, 1, "{filtered}");
    Ok(())
}

/// A JavaScript tracer runs only in a build with the `js-tracer` feature. Without it,
/// `debug_traceTransaction` refuses the tracer and the built-in tracers keep working (see
/// `crates/tn-reth/js-tracer.md`).
#[tokio::test]
async fn js_tracer_follows_the_build_feature() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "debug", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    let hash = mine_transfer(&served)?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");

    // reports the gas the transfer used, which only the traced execution knows
    let js = "{fault: function() {}, result: function(ctx) { return ctx.gasUsed }}";
    let traced = http
        .call::<_, Value>("debug_traceTransaction", rpc_params![hash, json!({"tracer": js})])
        .await;
    #[cfg(feature = "js-tracer")]
    assert_eq!(traced?, json!(21_000));
    #[cfg(not(feature = "js-tracer"))]
    assert_eq!(rpc_error(traced)?, (-32603, "JS Tracer is not enabled".to_string()));

    let call_frame: Value = http
        .call("debug_traceTransaction", rpc_params![hash, json!({"tracer": "callTracer"})])
        .await?;
    assert_eq!(field::<U64>(&call_frame, "gasUsed")?, U64::from(21_000));
    Ok(())
}

/// `--rpc.max-trace-filter-blocks` reaches the trace namespace: with a limit of 0 a two-block
/// range is refused while a one-block range is still served.
#[tokio::test]
async fn trace_filter_honours_max_trace_filter_blocks() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "trace", "--rpc.max-trace-filter-blocks", "0", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    mine_transfer(&served)?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");

    let (code, message) = rpc_error(
        http.call::<_, Value>(
            "trace_filter",
            rpc_params![json!({"fromBlock": "0x0", "toBlock": "0x1"})],
        )
        .await,
    )?;
    // the message names the configured limit (upstream 6d718d0c2, TN-0040)
    assert_eq!(code, -32602, "{message}");
    assert_eq!(message, "Block range too large; currently limited to 0 blocks");
    let single: Value = http
        .call("trace_filter", rpc_params![json!({"fromBlock": "0x1", "toBlock": "0x1"})])
        .await?;
    assert_eq!(array_len(&single)?, 1, "{single}");
    Ok(())
}

/// A call at a transaction index inside a block sees the block's pre-execution changes.
///
/// Block 1's EIP-2935 system call stores the genesis hash in the history contract before its
/// first transaction. `eth_callMany` and `debug_traceCallMany` at `transactionIndex` 0 replay
/// from genesis state, so the history contract must answer the genesis hash in both, as it does
/// to `eth_call` on block 1.
#[tokio::test]
async fn call_many_at_a_transaction_index_applies_pre_execution_changes() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = server_from_cli(
        &["--http", "--http.api", "eth,debug", "--ipcdisable"],
        &task_manager,
        &tmp_dir,
    )?;
    mine_transfer(&served)?;
    let http = served.server.http_methods(|_| true).expect("http is enabled");
    let genesis_hash = Bytes::from(served.chain.genesis_hash().to_vec());

    // the history contract's `get`: the hash of the block numbered by the 32-byte input
    let read_genesis_hash = json!({
        "to": alloy::eips::eip2935::HISTORY_STORAGE_ADDRESS,
        "input": B256::ZERO,
    });
    let at_index_0 = json!({"blockNumber": "0x1", "transactionIndex": 0});

    let on_block_1: Bytes = http.call("eth_call", rpc_params![&read_genesis_hash, "0x1"]).await?;
    assert_eq!(on_block_1, genesis_hash, "block 1's state holds the genesis hash");

    let call_many: Value = http
        .call(
            "eth_callMany",
            rpc_params![json!([{"transactions": [&read_genesis_hash]}]), &at_index_0],
        )
        .await?;
    assert_eq!(field::<Bytes>(&call_many[0][0], "value")?, genesis_hash, "{call_many}");

    let traced: Value = http
        .call(
            "debug_traceCallMany",
            rpc_params![
                json!([{"transactions": [&read_genesis_hash]}]),
                &at_index_0,
                json!({"tracer": "callTracer"})
            ],
        )
        .await?;
    assert_eq!(field::<Bytes>(&traced[0][0], "output")?, genesis_hash, "{traced}");
    Ok(())
}

/// Every task the RPC server spawns runs on the env's task manager: once the manager's tasks have
/// exited and the server and the env are dropped, the database is closed and opens again. On
/// reth's default executor the eth state cache and the fee-history task would still hold it.
#[tokio::test(flavor = "multi_thread")]
async fn rpc_tasks_release_the_database_on_shutdown() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let mut task_manager = TaskManager::default();
    let served = server_from_cli(&["--http", "--ipcdisable"], &task_manager, &tmp_dir)?;
    mine_transfer(&served)?;
    drop(served);
    task_manager.update_tasks();
    task_manager.signal_shutdown();
    task_manager.abort();
    let grace = std::time::Duration::from_secs(10);
    assert!(task_manager.wait_for_exit(grace).await, "tasks still ran: {task_manager}");
    // the pool's maintenance hands reloads to `spawn_blocking`, and such a closure outlives its
    // task by the moment it takes to finish, holding the provider meanwhile
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let stats = loop {
        match crate::db_table_stats(tmp_dir.path()) {
            Ok(stats) => break stats,
            Err(_) if std::time::Instant::now() < deadline => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await
            }
            Err(e) => return Err(e),
        }
    };
    assert!(!stats.is_empty(), "the reopened database lists its tables");
    Ok(())
}
