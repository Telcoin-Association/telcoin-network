//! `--forward-txs` through the production RPC registration (`RethEnv::get_rpc_server`).

use super::*;
use crate::rpc_tx_forward::{
    parse_forward_targets,
    tests::{FakeUpstream, Reply},
    TxForwardConfig,
};
use alloy::consensus::{transaction::RlpEcdsaEncodableTx as _, Signed, TxLegacy};
use jsonrpsee::{types::ErrorObject, Methods, MethodsError};
use reth_primitives_traits::crypto::secp256k1::sign_message;
use reth_rpc_eth_types::{EthApiError, RpcInvalidTransactionError};
use reth_transaction_pool::{
    EthBlobTransactionSidecar, EthPoolTransaction as _, TransactionOrigin,
};
use std::collections::BTreeSet;
use tn_types::{EthSignature, SignableTransaction as _, TxKind};

/// A temp env over `chain` that forwards submissions to `targets`, with `--rpc.txfeecap`
/// `cap_wei` (0 disables the cap) and `--sanitize-txs` set to `sanitize`.
fn forwarding_env(
    chain: Arc<RethChainSpec>,
    targets: &str,
    cap_wei: u128,
    sanitize: bool,
    rpc_args: reth_node_core::args::RpcServerArgs,
    task_manager: &TaskManager,
    tmp_dir: &TempDir,
) -> eyre::Result<RethEnv> {
    let tx_forward =
        TxForwardConfig { targets: Some(parse_forward_targets(targets)?), sanitize, mirror: false };
    RethEnv::new_for_temp_chain_with_tx_forward(
        chain,
        tmp_dir.path(),
        task_manager,
        None,
        reth_node_core::args::RpcServerArgs { rpc_tx_fee_cap: cap_wei, ..rpc_args },
        tx_forward,
    )
}

/// A temp env over `chain` that forwards submissions to `targets` with `--forward-txs-mirror`
/// on.
fn mirroring_env(
    chain: Arc<RethChainSpec>,
    targets: &str,
    task_manager: &TaskManager,
    tmp_dir: &TempDir,
) -> eyre::Result<RethEnv> {
    let tx_forward = TxForwardConfig {
        targets: Some(parse_forward_targets(targets)?),
        sanitize: false,
        mirror: true,
    };
    RethEnv::new_for_temp_chain_with_tx_forward(
        chain,
        tmp_dir.path(),
        task_manager,
        None,
        Default::default(),
        tx_forward,
    )
}

/// Wait up to five seconds for the mirror task to put `hash` into `pool`.
async fn mirrored(pool: &WorkerTxPool, hash: B256) -> eyre::Result<()> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while pool.get(&hash).is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| eyre::eyre!("{hash} never reached the local pool"))
}

/// Worker `worker_id`'s production RPC server on `reth_env`, with its own pool.
fn worker_server(
    reth_env: &RethEnv,
    accumulator: &GasAccumulator,
    worker_id: WorkerId,
) -> eyre::Result<(RpcServer, WorkerTxPool)> {
    let pool = reth_env.init_txn_pool(accumulator.base_fee(worker_id))?;
    let server = reth_env.get_rpc_server(
        pool.clone(),
        WorkerNetwork::new_for_test(reth_env.chainspec()),
        accumulator.worker_base_fee(worker_id),
        // a forwarding node is an observer, which the mode check admits
        || NodeMode::Observer,
        RpcModule::new(()),
    )?;
    Ok((server, pool))
}

/// A signed transfer at [`MIN_PROTOCOL_BASE_FEE`] per gas from the factory's funded account:
/// raw bytes and hash. The local pool would admit it, so only forwarding keeps it out.
fn transfer(
    chain: &Arc<RethChainSpec>,
    factory: &mut TransactionFactory,
    gas_limit: u64,
) -> (Bytes, B256) {
    let tx = factory.create_eip1559(
        chain.clone(),
        Some(gas_limit),
        MIN_PROTOCOL_BASE_FEE.into(),
        Some(Address::ZERO),
        U256::from(100),
        Bytes::new(),
    );
    (Bytes::from(tx.encoded_2718()), *tx.hash())
}

/// The handlers are swapped in place: a forwarding server exposes exactly the method set a
/// non-forwarding server does, the two submission methods included. Which of those methods
/// reach the upstream is pinned by [`test_read_methods_are_never_forwarded`].
#[tokio::test]
async fn test_forwarder_module_exposes_only_submission_methods() -> eyre::Result<()> {
    let task_manager = TaskManager::default();
    let accumulator = GasAccumulator::new(1);
    let upstream = FakeUpstream::start(Reply::Hash(B256::ZERO)).await?;
    let forwarding_dir = TempDir::new()?;
    let forwarding_reth = forwarding_env(
        Arc::new(test_genesis().into()),
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &forwarding_dir,
    )?;
    let plain_dir = TempDir::new()?;
    let plain_env = RethEnv::new_for_temp_chain_with_rpc_args(
        Arc::new(test_genesis().into()),
        plain_dir.path(),
        &task_manager,
        None,
        Default::default(),
    )?;

    let names = |server: &RpcServer| -> BTreeSet<&'static str> {
        server.methods_by(|_| true).method_names().collect()
    };
    let forwarding = names(&worker_server(&forwarding_reth, &accumulator, 0)?.0);
    let plain = names(&worker_server(&plain_env, &accumulator, 0)?.0);

    assert_eq!(forwarding, plain);
    assert!(forwarding.contains("eth_sendRawTransaction"));
    assert!(forwarding.contains("eth_sendRawTransactionSync"));
    Ok(())
}

/// Reads and `eth_sendTransaction` stay local; only `eth_sendRawTransaction` reaches the
/// upstream. The upstream serves every method name the node exposes, so a leaked call would be
/// recorded rather than refused as an unknown method.
#[tokio::test]
async fn test_read_methods_are_never_forwarded() -> eyre::Result<()> {
    let task_manager = TaskManager::default();
    let accumulator = GasAccumulator::new(1);
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    let (raw, hash) = transfer(&chain, &mut factory, 21_000);

    // learn the node's method names from a non-forwarding server: the previous test pins that
    // forwarding exposes the same set
    let plain_dir = TempDir::new()?;
    let plain_env = RethEnv::new_for_temp_chain_with_rpc_args(
        chain.clone(),
        plain_dir.path(),
        &task_manager,
        None,
        Default::default(),
    )?;
    let names: Vec<&'static str> =
        worker_server(&plain_env, &accumulator, 0)?.0.methods_by(|_| true).method_names().collect();
    let upstream = FakeUpstream::serving(names, Reply::Hash(hash)).await?;

    let tmp_dir = TempDir::new()?;
    let reth_env = forwarding_env(
        chain,
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &tmp_dir,
    )?;
    let methods = worker_server(&reth_env, &accumulator, 0)?.0.methods_by(|_| true);

    let sender = factory.address();
    let call = serde_json::json!({ "from": sender, "to": Address::ZERO, "value": "0x1" });
    let reads = [
        ("eth_blockNumber", rpc_params![]),
        ("eth_chainId", rpc_params![]),
        ("eth_getBalance", rpc_params![sender, "latest"]),
        ("eth_getTransactionCount", rpc_params![sender, "latest"]),
        ("eth_getTransactionCount", rpc_params![sender, "pending"]),
        ("eth_call", rpc_params![call.clone(), "latest"]),
        ("eth_estimateGas", rpc_params![call.clone()]),
        ("eth_gasPrice", rpc_params![]),
        ("eth_feeHistory", rpc_params!["0x1", "latest", Vec::<f64>::new()]),
        ("eth_getTransactionByHash", rpc_params![hash]),
    ];
    for (method, params) in reads {
        // an answer or a local error both stay local; only the upstream's recorder matters
        let _ = methods.call::<_, serde_json::Value>(method, params).await;
    }
    methods
        .call::<_, B256>("eth_sendTransaction", rpc_params![call])
        .await
        .expect_err("no local signer, and the request is not forwarded");
    assert!(upstream.calls().is_empty(), "reads reached the upstream: {:?}", upstream.methods());

    let accepted: B256 = methods.call("eth_sendRawTransaction", rpc_params![raw]).await?;
    assert_eq!(accepted, hash);
    assert_eq!(upstream.methods(), ["eth_sendRawTransaction"]);
    Ok(())
}

/// Forward-only: the accepted transaction never enters the observer's pool, so its batch
/// builder cannot send it a second time.
#[tokio::test]
async fn test_forwarded_tx_not_inserted_in_local_pool() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let (raw, hash) = transfer(&chain, &mut TransactionFactory::new(), 21_000);
    let upstream = FakeUpstream::start(Reply::Hash(hash)).await?;
    let reth_env = forwarding_env(
        chain,
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &tmp_dir,
    )?;
    let (server, pool) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;

    let accepted: B256 =
        server.methods_by(|_| true).call("eth_sendRawTransaction", rpc_params![raw]).await?;

    assert_eq!(accepted, hash);
    assert_eq!(upstream.calls().len(), 1);
    assert_eq!(pool.pool_size().pending, 0);
    assert!(pool.get(&hash).is_none());
    Ok(())
}

/// With `--forward-txs-mirror`, a transaction the upstream accepted lands in this worker's pool
/// as a private transaction, so `eth_getTransactionByHash` and the `pending` nonce on this node
/// see it before it executes. Both submission methods mirror; the upstream still receives each
/// transaction exactly once.
#[tokio::test]
async fn test_mirror_inserts_private_after_upstream_accept() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    let sender = factory.address();
    let (raw, hash) = transfer(&chain, &mut factory, 21_000);
    let (sync_raw, sync_hash) = transfer(&chain, &mut factory, 21_000);
    // one reply for both calls is enough: the mirror recovers the bytes itself
    let upstream = FakeUpstream::start(Reply::Hash(hash)).await?;
    let reth_env = mirroring_env(chain, &upstream.url, &task_manager, &tmp_dir)?;
    let (server, pool) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;
    let methods = server.methods_by(|_| true);

    let accepted: B256 = methods.call("eth_sendRawTransaction", rpc_params![raw]).await?;
    assert_eq!(accepted, hash);
    mirrored(&pool, hash).await?;

    let pooled = pool.get(&hash).ok_or_else(|| eyre::eyre!("mirrored transaction missing"))?;
    assert_eq!(pooled.origin, TransactionOrigin::Private);
    let by_hash: Option<serde_json::Value> =
        methods.call("eth_getTransactionByHash", rpc_params![hash]).await?;
    let by_hash = by_hash.ok_or_else(|| eyre::eyre!("eth_getTransactionByHash returned null"))?;
    assert_eq!(by_hash.get("blockNumber"), Some(&serde_json::Value::Null), "still pending");
    let pending: U256 =
        methods.call("eth_getTransactionCount", rpc_params![sender, "pending"]).await?;
    assert_eq!(pending, U256::from(1));

    // the sync method forwards, then waits for a receipt this idle chain never produces; the
    // mirror copy starts as soon as the upstream accepts, before that wait
    let sync_call = tokio::spawn({
        let methods = methods.clone();
        async move {
            methods
                .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![sync_raw])
                .await
        }
    });
    mirrored(&pool, sync_hash).await?;
    sync_call.abort();
    let pending: U256 =
        methods.call("eth_getTransactionCount", rpc_params![sender, "pending"]).await?;
    assert_eq!(pending, U256::from(2));
    assert_eq!(upstream.calls().len(), 2, "each transaction is forwarded once");
    Ok(())
}

/// With `--forward-txs-mirror`, a transaction the upstream refused, or that no target answered
/// for, never reaches this node's pool: only an upstream acceptance starts the mirror copy.
#[tokio::test]
async fn test_mirror_skips_upstream_rejected() -> eyre::Result<()> {
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    let (raw, hash) = transfer(&chain, &mut factory, 21_000);
    let refusing =
        FakeUpstream::start(Reply::Error(ErrorObject::owned(-32000, "nonce too low", None::<()>)))
            .await?;
    let closed = crate::rpc_tx_forward::tests::closed_endpoint()?;

    for target in [refusing.url.clone(), closed] {
        let tmp_dir = TempDir::new()?;
        let reth_env = mirroring_env(chain.clone(), &target, &task_manager, &tmp_dir)?;
        let (server, pool) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;
        let methods = server.methods_by(|_| true);

        methods
            .call::<_, B256>("eth_sendRawTransaction", rpc_params![raw.clone()])
            .await
            .expect_err("the upstream did not accept the transaction");
        methods
            .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![raw.clone()])
            .await
            .expect_err("the upstream did not accept the transaction");
        // give a wrongly spawned insert time to land before checking it did not
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert!(pool.get(&hash).is_none(), "a refused transaction reached the pool");
        assert_eq!(pool.pool_size().total, 0);
    }
    assert_eq!(refusing.calls().len(), 2);
    Ok(())
}

/// The sync method forwards a plain `eth_sendRawTransaction` and passes the upstream's error
/// through unchanged.
#[tokio::test]
async fn test_sync_submission_forwards_plain_send_raw_transaction() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let (raw, _) = transfer(&chain, &mut TransactionFactory::new(), 21_000);
    let error = ErrorObject::owned(-32000, "nonce too low", Some(serde_json::json!({"next": 5})));
    let upstream = FakeUpstream::start(Reply::Error(error.clone())).await?;
    let reth_env = forwarding_env(
        chain,
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &tmp_dir,
    )?;
    let (server, _) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;

    let err = server
        .methods_by(|_| true)
        .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![raw])
        .await
        .expect_err("the upstream error comes back");

    assert!(matches!(err, MethodsError::JsonRpc(ref e) if *e == error), "unexpected: {err:?}");
    assert_eq!(upstream.methods(), ["eth_sendRawTransaction"]);
    Ok(())
}

/// The HTTP registration gets the forwarder too. `methods_by` unions transports and keeps the
/// first occurrence, so serve HTTP alone and check its registration directly.
#[tokio::test]
async fn test_http_transport_gets_the_forwarder() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let (raw, hash) = transfer(&chain, &mut TransactionFactory::new(), 21_000);
    let upstream = FakeUpstream::start(Reply::Hash(hash)).await?;
    let rpc_args =
        reth_node_core::args::RpcServerArgs { http: true, ipcdisable: true, ..Default::default() };
    let reth_env =
        forwarding_env(chain, &upstream.url, 0, false, rpc_args, &task_manager, &tmp_dir)?;
    let (server, pool) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;

    let accepted: B256 = server
        .methods_by(|name| name.starts_with("eth_send"))
        .call("eth_sendRawTransaction", rpc_params![raw])
        .await?;

    assert_eq!(accepted, hash);
    assert_eq!(upstream.calls().len(), 1);
    assert_eq!(pool.pool_size().pending, 0);
    Ok(())
}

/// Every worker's server shares one forwarder: a demotion caused through worker 0 still holds
/// when worker 1 submits.
#[tokio::test]
async fn test_worker_servers_share_one_forwarder() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    let (first_raw, first_hash) = transfer(&chain, &mut factory, 21_000);
    let (second_raw, _) = transfer(&chain, &mut factory, 21_000);
    let flaky = FakeUpstream::start(Reply::Garbage).await?;
    let healthy = FakeUpstream::start(Reply::Hash(first_hash)).await?;
    let targets = format!("{},{}", flaky.url, healthy.url);
    let reth_env =
        forwarding_env(chain, &targets, 0, false, Default::default(), &task_manager, &tmp_dir)?;
    let accumulator = GasAccumulator::new(2);
    let (worker_zero, _) = worker_server(&reth_env, &accumulator, 0)?;
    let (worker_one, _) = worker_server(&reth_env, &accumulator, 1)?;

    let _: B256 = worker_zero
        .methods_by(|_| true)
        .call("eth_sendRawTransaction", rpc_params![first_raw])
        .await?;
    assert_eq!((flaky.calls().len(), healthy.calls().len()), (1, 1));

    let _: B256 = worker_one
        .methods_by(|_| true)
        .call("eth_sendRawTransaction", rpc_params![second_raw])
        .await?;
    assert_eq!(
        (flaky.calls().len(), healthy.calls().len()),
        (1, 2),
        "worker 1 sees the demotion worker 0 caused"
    );
    Ok(())
}

/// With the cap off (the default), the client's bytes reach the upstream untouched, even bytes
/// that are not a transaction, and the upstream's verdict comes back unchanged.
#[tokio::test]
async fn test_fast_path_forwards_bytes_untouched() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let error = ErrorObject::owned(-32602, "failed to decode signed transaction", None::<()>);
    let upstream = FakeUpstream::start(Reply::Error(error.clone())).await?;
    let reth_env = forwarding_env(
        Arc::new(test_genesis().into()),
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &tmp_dir,
    )?;
    let (server, _) = worker_server(&reth_env, &GasAccumulator::new(1), 0)?;
    let junk = Bytes::from_static(b"not a transaction");

    let err = server
        .methods_by(|_| true)
        .call::<_, B256>("eth_sendRawTransaction", rpc_params![junk.clone()])
        .await
        .expect_err("the upstream refuses the junk");

    assert!(matches!(err, MethodsError::JsonRpc(ref e) if *e == error), "unexpected: {err:?}");
    assert_eq!(
        upstream.calls(),
        [("eth_sendRawTransaction".to_string(), format!("[\"{junk}\"]"))],
        "forwarded byte for byte"
    );
    Ok(())
}

/// `--rpc.txfeecap` gates forwarding exactly as it gates the local pool: an over-cap
/// transaction gets reth's cap error and no target sees it.
#[tokio::test]
async fn test_fee_cap_applies_before_forward_without_sanitize() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    // cap `TX_FEE_CAP`: 21,000 gas at the minimum fee is under it, 1,000,000 gas is over
    let (under_raw, under_hash) = transfer(&chain, &mut factory, 21_000);
    let (over_raw, _) = transfer(&chain, &mut factory, 1_000_000);
    let upstream = FakeUpstream::start(Reply::Hash(under_hash)).await?;
    let reth_env = forwarding_env(
        chain,
        &upstream.url,
        TX_FEE_CAP,
        false,
        Default::default(),
        &task_manager,
        &tmp_dir,
    )?;
    let methods = worker_server(&reth_env, &GasAccumulator::new(1), 0)?.0.methods_by(|_| true);

    let err = methods
        .call::<_, B256>("eth_sendRawTransaction", rpc_params![over_raw.clone()])
        .await
        .expect_err("over the cap");
    let over_cap_fee = 1_000_000 * u128::from(MIN_PROTOCOL_BASE_FEE);
    assert!(
        err.to_string().contains(&format!(
            "tx fee ({over_cap_fee} wei) exceeds the configured cap ({TX_FEE_CAP} wei)"
        )),
        "unexpected error: {err}"
    );
    let err = methods
        .call::<_, serde_json::Value>("eth_sendRawTransactionSync", rpc_params![over_raw])
        .await
        .expect_err("over the cap on the sync method");
    assert!(err.to_string().contains("exceeds the configured cap"), "unexpected error: {err}");
    assert!(upstream.calls().is_empty(), "an over-cap transaction must not be forwarded");

    let accepted: B256 = methods.call("eth_sendRawTransaction", rpc_params![under_raw]).await?;
    assert_eq!(accepted, under_hash);
    assert_eq!(upstream.calls().len(), 1);
    Ok(())
}

/// The secp256k1 group order: `n - s` turns a canonical signature into its high-s twin.
const SECP256K1N_ORDER: &str = "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141";

/// Worker 0's methods on a temp env that forwards to `upstream` with `--sanitize-txs` and
/// `--rpc.txfeecap` `cap_wei`.
fn sanitizing_methods(
    chain: Arc<RethChainSpec>,
    upstream: &FakeUpstream,
    cap_wei: u128,
    task_manager: &TaskManager,
    tmp_dir: &TempDir,
) -> eyre::Result<Methods> {
    let reth_env = forwarding_env(
        chain,
        &upstream.url,
        cap_wei,
        true,
        Default::default(),
        task_manager,
        tmp_dir,
    )?;
    Ok(worker_server(&reth_env, &GasAccumulator::new(1), 0)?.0.methods_by(|_| true))
}

/// Submit `raw` on both submission methods of a sanitizing forwarder: each must return
/// exactly `expected`, and no target may see the transaction.
async fn assert_sanitize_refuses(
    chain: Arc<RethChainSpec>,
    raw: Bytes,
    expected: EthApiError,
) -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let upstream = FakeUpstream::start(Reply::Hash(B256::ZERO)).await?;
    let methods = sanitizing_methods(chain, &upstream, 0, &task_manager, &tmp_dir)?;
    let expected = ErrorObject::from(expected);

    for method in ["eth_sendRawTransaction", "eth_sendRawTransactionSync"] {
        let err = methods
            .call::<_, serde_json::Value>(method, rpc_params![raw.clone()])
            .await
            .expect_err("refused before forwarding");
        assert!(
            matches!(err, MethodsError::JsonRpc(ref e) if *e == expected),
            "{method}: unexpected {err:?}"
        );
    }
    assert!(upstream.calls().is_empty(), "a refused transaction must not be forwarded");
    Ok(())
}

/// A transfer using `gas_limit` whose signature is the high-s twin of a valid one. Its signer
/// recovers under lax rules, so only the canonical-signature rule rejects it.
fn high_s_transfer(
    chain: &Arc<RethChainSpec>,
    factory: &mut TransactionFactory,
    gas_limit: u64,
) -> Bytes {
    let signed = factory.create_eip1559(
        chain.clone(),
        Some(gas_limit),
        MIN_PROTOCOL_BASE_FEE.into(),
        Some(Address::ZERO),
        U256::from(100),
        Bytes::new(),
    );
    let (tx, signature, _) =
        signed.as_eip1559().expect("an eip-1559 transaction").clone().into_parts();
    let order = U256::from_str_radix(SECP256K1N_ORDER, 16).expect("valid hex");
    let high_s = EthSignature::new(signature.r(), order - signature.s(), !signature.v());
    let hash = tx.tx_hash(&high_s);
    Bytes::from(Signed::new_unchecked(tx, high_s, hash).encoded_2718())
}

/// A signed EIP-7702 transaction from the factory's account.
fn eip7702(chain: &Arc<RethChainSpec>, factory: &mut TransactionFactory) -> Bytes {
    Bytes::from(
        factory.create_eip7702(chain.chain.id(), None, MIN_PROTOCOL_BASE_FEE.into()).encoded_2718(),
    )
}

/// A signed EIP-4844 transaction in its network form, sidecar attached.
fn eip4844(chain: &Arc<RethChainSpec>, factory: &mut TransactionFactory) -> Bytes {
    let mut pooled =
        factory.create_eip4844_pooled(chain.clone(), None, MIN_PROTOCOL_BASE_FEE.into());
    let EthBlobTransactionSidecar::Present(sidecar) = pooled.take_blob() else {
        panic!("the factory attaches a sidecar");
    };
    let pooled = pooled.try_into_pooled_eip4844(Arc::new(sidecar)).expect("a blob transaction");
    Bytes::from(pooled.encoded_2718())
}

/// A transfer signed for chain id 1 instead of the test chain.
fn wrong_chain_transfer(factory: &mut TransactionFactory) -> Bytes {
    let tx = factory.create_explicit_eip1559(
        Some(1),
        None,
        None,
        Some(MIN_PROTOCOL_BASE_FEE.into()),
        Some(21_000),
        Some(Address::ZERO),
        Some(U256::from(100)),
        None,
        None,
    );
    Bytes::from(tx.encoded_2718())
}

/// A legacy (pre-EIP-155) transfer that names no chain id.
fn legacy_without_chain_id() -> Bytes {
    let tx = TxLegacy {
        chain_id: None,
        nonce: 0,
        gas_price: MIN_PROTOCOL_BASE_FEE.into(),
        gas_limit: 21_000,
        to: TxKind::Call(Address::ZERO),
        value: U256::from(100),
        input: Bytes::new(),
    };
    let signature =
        sign_message(B256::repeat_byte(0x11), tx.signature_hash()).expect("a valid secret key");
    Bytes::from(tx.into_signed(signature).encoded_2718())
}

#[tokio::test]
async fn test_sanitize_rejects_empty() -> eyre::Result<()> {
    assert_sanitize_refuses(
        Arc::new(test_genesis().into()),
        Bytes::new(),
        EthApiError::EmptyRawTransactionData,
    )
    .await
}

#[tokio::test]
async fn test_sanitize_rejects_undecodable() -> eyre::Result<()> {
    assert_sanitize_refuses(
        Arc::new(test_genesis().into()),
        Bytes::from_static(b"not a transaction"),
        EthApiError::FailedToDecodeSignedTransaction,
    )
    .await
}

#[tokio::test]
async fn test_sanitize_rejects_bad_signature() -> eyre::Result<()> {
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let raw = high_s_transfer(&chain, &mut TransactionFactory::new(), 21_000);
    assert_sanitize_refuses(chain, raw, EthApiError::InvalidTransactionSignature).await
}

#[tokio::test]
async fn test_sanitize_rejects_eip7702() -> eyre::Result<()> {
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let raw = eip7702(&chain, &mut TransactionFactory::new());
    let expected = EthApiError::InvalidTransaction(RpcInvalidTransactionError::TxTypeNotSupported);
    assert_sanitize_refuses(chain, raw, expected).await
}

#[tokio::test]
async fn test_sanitize_rejects_eip4844() -> eyre::Result<()> {
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let raw = eip4844(&chain, &mut TransactionFactory::new());
    let expected = EthApiError::InvalidTransaction(RpcInvalidTransactionError::TxTypeNotSupported);
    assert_sanitize_refuses(chain, raw, expected).await
}

#[tokio::test]
async fn test_sanitize_rejects_wrong_chain_id() -> eyre::Result<()> {
    let raw = wrong_chain_transfer(&mut TransactionFactory::new());
    let expected = EthApiError::InvalidTransaction(RpcInvalidTransactionError::InvalidChainId);
    assert_sanitize_refuses(Arc::new(test_genesis().into()), raw, expected).await
}

/// A sanitizing forwarder refuses each bad submission with exactly the error object a
/// non-forwarding node returns for the same bytes from reth's own submission path.
#[tokio::test]
async fn test_sanitize_errors_match_reth_local_path() -> eyre::Result<()> {
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    let cases = [
        ("empty", Bytes::new()),
        ("undecodable", Bytes::from_static(b"not a transaction")),
        ("high-s signature", high_s_transfer(&chain, &mut factory, 21_000)),
        ("eip-7702", eip7702(&chain, &mut factory)),
        ("eip-4844", eip4844(&chain, &mut factory)),
        ("wrong chain id", wrong_chain_transfer(&mut factory)),
    ];

    let upstream = FakeUpstream::start(Reply::Hash(B256::ZERO)).await?;
    let forwarding_dir = TempDir::new()?;
    let forwarding =
        sanitizing_methods(chain.clone(), &upstream, 0, &task_manager, &forwarding_dir)?;
    let plain_dir = TempDir::new()?;
    let plain_env = RethEnv::new_for_temp_chain_with_rpc_args(
        chain,
        plain_dir.path(),
        &task_manager,
        None,
        Default::default(),
    )?;
    let local = worker_server(&plain_env, &GasAccumulator::new(1), 0)?.0.methods_by(|_| true);

    for (case, raw) in cases {
        let forwarded =
            forwarding.call::<_, B256>("eth_sendRawTransaction", rpc_params![raw.clone()]).await;
        let reth = local.call::<_, B256>("eth_sendRawTransaction", rpc_params![raw]).await;
        match (forwarded, reth) {
            (Err(MethodsError::JsonRpc(forwarded)), Err(MethodsError::JsonRpc(reth))) => {
                assert_eq!(forwarded, reth, "{case}");
            }
            other => panic!("{case}: both paths must refuse with a JSON-RPC error: {other:?}"),
        }
    }
    assert!(upstream.calls().is_empty(), "no refused transaction may be forwarded");
    Ok(())
}

/// Sanitizing forwards what passes, byte for byte: a valid EIP-1559 transfer and a legacy
/// transfer that names no chain id (reth's pool accepts it too).
#[tokio::test]
async fn test_sanitize_forwards_valid_and_legacy_without_chain_id() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let (valid, hash) = transfer(&chain, &mut TransactionFactory::new(), 21_000);
    let legacy = legacy_without_chain_id();
    let upstream = FakeUpstream::start(Reply::Hash(hash)).await?;
    let methods = sanitizing_methods(chain, &upstream, 0, &task_manager, &tmp_dir)?;

    for raw in [&valid, &legacy] {
        let accepted: B256 =
            methods.call("eth_sendRawTransaction", rpc_params![raw.clone()]).await?;
        assert_eq!(accepted, hash);
    }
    let sent = |raw: &Bytes| ("eth_sendRawTransaction".to_string(), format!("[\"{raw}\"]"));
    assert_eq!(upstream.calls(), [sent(&valid), sent(&legacy)]);
    Ok(())
}

/// With `--sanitize-txs` the fee cap still gates forwarding, and it is checked before the
/// signature, as on the non-sanitizing path.
#[tokio::test]
async fn test_fee_cap_applies_before_forward_with_sanitize() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let mut factory = TransactionFactory::new();
    // cap `TX_FEE_CAP`: 21,000 gas at the minimum fee is under it, 1,000,000 gas is over
    let (under_raw, under_hash) = transfer(&chain, &mut factory, 21_000);
    let (over_raw, _) = transfer(&chain, &mut factory, 1_000_000);
    let high_s_over = high_s_transfer(&chain, &mut factory, 1_000_000);
    let upstream = FakeUpstream::start(Reply::Hash(under_hash)).await?;
    let methods = sanitizing_methods(chain, &upstream, TX_FEE_CAP, &task_manager, &tmp_dir)?;
    let over_cap_fee = 1_000_000 * u128::from(MIN_PROTOCOL_BASE_FEE);

    for method in ["eth_sendRawTransaction", "eth_sendRawTransactionSync"] {
        let err = methods
            .call::<_, serde_json::Value>(method, rpc_params![over_raw.clone()])
            .await
            .expect_err("over the cap");
        assert!(
            err.to_string().contains(&format!(
                "tx fee ({over_cap_fee} wei) exceeds the configured cap ({TX_FEE_CAP} wei)"
            )),
            "{method}: unexpected error: {err}"
        );
    }
    // over the cap with a bad signature too: the cap is checked first
    let err = methods
        .call::<_, B256>("eth_sendRawTransaction", rpc_params![high_s_over])
        .await
        .expect_err("over the cap and high-s");
    assert!(err.to_string().contains("exceeds the configured cap"), "unexpected error: {err}");
    assert!(upstream.calls().is_empty(), "a refused transaction must not be forwarded");

    let accepted: B256 = methods.call("eth_sendRawTransaction", rpc_params![under_raw]).await?;
    assert_eq!(accepted, under_hash);
    assert_eq!(upstream.calls().len(), 1);
    Ok(())
}

/// The committee-member warning fires on the first call only, and never on a node that does
/// not forward.
#[tokio::test]
async fn test_committee_member_warning_fires_once_and_only_when_forwarding() -> eyre::Result<()> {
    let task_manager = TaskManager::default();
    let upstream = FakeUpstream::start(Reply::Hash(B256::ZERO)).await?;
    let forwarding_dir = TempDir::new()?;
    let forwarding = forwarding_env(
        Arc::new(test_genesis().into()),
        &upstream.url,
        0,
        false,
        Default::default(),
        &task_manager,
        &forwarding_dir,
    )?;
    let plain_dir = TempDir::new()?;
    let plain = RethEnv::new_for_temp_chain_with_rpc_args(
        Arc::new(test_genesis().into()),
        plain_dir.path(),
        &task_manager,
        None,
        Default::default(),
    )?;

    assert!(forwarding.forwards_transactions());
    assert!(forwarding.warn_if_forwarding_on_committee_member(), "first call warns");
    assert!(!forwarding.warn_if_forwarding_on_committee_member(), "later calls stay quiet");
    // clones share the forwarder, so another worker's handle stays quiet too
    assert!(!forwarding.clone().warn_if_forwarding_on_committee_member());

    assert!(!plain.forwards_transactions());
    assert!(!plain.warn_if_forwarding_on_committee_member(), "nothing to warn about");
    Ok(())
}
