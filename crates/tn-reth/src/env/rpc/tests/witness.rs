//! The execution-witness methods through the production RPC registration: an epoch-closing block
//! is refused with an error that says why, every other block still gets its witness (#1589).

use super::*;
use crate::{
    payload::TNPayload,
    rpc_witness::EPOCH_CLOSE_WITNESS_CODE,
    test_utils::{
        consensus_output_for_tests, execute_payload_and_update_canonical_chain,
        test_genesis_with_consensus_registry,
    },
};
use alloy::{
    consensus::BlockHeader as _, rlp::Encodable as _, rpc::types::debug::ExecutionWitness,
};
use jsonrpsee::MethodsError;
use reth_primitives_traits::SealedHeader;
use serde_json::Value;

/// A chain whose block 1 carries a transfer and whose block 2 closes epoch 0, served with `debug`
/// on HTTP and without it on WebSocket.
struct WitnessChain {
    /// The HTTP methods, `debug` included.
    http: Methods,
    /// The WebSocket methods, `eth` only.
    ws: Methods,
    /// Genesis, the parent of block 1.
    genesis: SealedHeader,
    /// Block 1, an ordinary block.
    ordinary: SealedHeader,
    /// Block 2, the block that closes epoch 0.
    closing: SealedHeader,
}

/// Build [`WitnessChain`] on a genesis with a deployed ConsensusRegistry, which the epoch close
/// calls.
fn witness_chain(task_manager: &TaskManager, tmp_dir: &TempDir) -> eyre::Result<WitnessChain> {
    init_reth_defaults();
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis_with_consensus_registry(4).into());
    let rpc_args = reth_node_core::args::RpcServerArgs {
        http: true,
        http_api: Some(vec![RethRpcModule::Debug].into()),
        ws: true,
        ws_api: Some(vec![RethRpcModule::Eth].into()),
        ipcdisable: true,
        ..Default::default()
    };
    let env = RethEnv::new_for_temp_chain_with_rpc_args(
        chain.clone(),
        tmp_dir.path(),
        task_manager,
        None,
        rpc_args,
    )?;

    let transfer = TransactionFactory::new().create_eip1559(
        chain.clone(),
        Some(21_000),
        u128::from(MIN_PROTOCOL_BASE_FEE),
        Some(Address::ZERO),
        U256::from(100),
        Bytes::new(),
    );
    let output = consensus_output_for_tests(1, 0, 1, false);
    let payload = TNPayload::new_for_test(chain.sealed_genesis_header(), &output);
    let ordinary =
        execute_payload_and_update_canonical_chain(&env, payload, vec![transfer.encoded_2718()])?
            .recovered_block
            .clone_sealed_header();
    let output = consensus_output_for_tests(2, 0, 2, true);
    let payload = TNPayload::new_for_test(ordinary.clone(), &output);
    let closing = execute_payload_and_update_canonical_chain(&env, payload, vec![])?
        .recovered_block
        .clone_sealed_header();
    assert!(ordinary.extra_data().is_empty(), "block 1 closes no epoch");
    assert_eq!(closing.extra_data().len(), 32, "block 2 closes epoch 0");

    let pool = env.init_txn_pool(BaseFeeContainer::default())?;
    let network = WorkerNetwork::new_for_test(env.chainspec());
    let server = env.get_rpc_server(
        pool,
        network,
        GasAccumulator::new(1).worker_base_fee(0),
        || NodeMode::CvvActive,
        RpcModule::new(()),
    )?;
    Ok(WitnessChain {
        http: server.http_methods(|_| true).expect("http is enabled"),
        ws: server.ws_methods(|_| true).expect("ws is enabled"),
        genesis: chain.sealed_genesis_header(),
        ordinary,
        closing,
    })
}

/// The JSON-RPC error code and message of a call that must fail.
fn rpc_error<T: std::fmt::Debug>(result: Result<T, MethodsError>) -> eyre::Result<(i32, String)> {
    match result {
        Err(MethodsError::JsonRpc(error)) => Ok((error.code(), error.message().to_string())),
        other => Err(eyre::eyre!("expected a JSON-RPC error, got {other:?}")),
    }
}

/// A witness request for the epoch-closing block fails with the epoch-close error, whether the
/// block is named by number, by the `latest` tag or by hash.
#[tokio::test]
async fn test_witness_of_epoch_closing_block_is_refused() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = witness_chain(&task_manager, &tmp_dir)?;
    let expected = format!(
        "no execution witness for block 2 ({}): it closes an epoch, and the node cannot \
         re-execute an epoch close with the leader counts and gas totals the block used",
        served.closing.hash()
    );

    for block in [Value::from("0x2"), Value::from("latest")] {
        let result = served
            .http
            .call::<_, ExecutionWitness>("debug_executionWitness", [block.clone()])
            .await;
        assert_eq!(rpc_error(result)?, (EPOCH_CLOSE_WITNESS_CODE, expected.clone()), "{block}");
    }
    let result = served
        .http
        .call::<_, ExecutionWitness>("debug_executionWitnessByBlockHash", [served.closing.hash()])
        .await;
    assert_eq!(rpc_error(result)?, (EPOCH_CLOSE_WITNESS_CODE, expected));
    Ok(())
}

/// `witness` with its node, code and key lists sorted: reth fills them from hash maps, so two
/// witnesses of one block can list the same entries in a different order.
fn sorted(mut witness: ExecutionWitness) -> ExecutionWitness {
    witness.state.sort();
    witness.codes.sort();
    witness.keys.sort();
    witness
}

/// An ordinary block still gets its witness, the same by number and by hash, and a block the
/// node does not have still answers reth's `block not found`.
#[tokio::test]
async fn test_witness_of_ordinary_block_is_served() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = witness_chain(&task_manager, &tmp_dir)?;

    let by_number: ExecutionWitness = served.http.call("debug_executionWitness", ["0x1"]).await?;
    let by_hash: ExecutionWitness =
        served.http.call("debug_executionWitnessByBlockHash", [served.ordinary.hash()]).await?;
    let by_number = sorted(by_number);
    assert_eq!(by_number, sorted(by_hash));
    assert!(!by_number.state.is_empty(), "the witness carries trie nodes");
    assert!(
        by_number.keys.iter().any(|key| key.as_ref() == Address::ZERO.as_slice()),
        "the transfer's recipient is a witnessed key"
    );
    let mut parent = Vec::new();
    served.genesis.header().encode(&mut parent);
    assert_eq!(by_number.headers, vec![Bytes::from(parent)], "the parent header alone");

    let (code, message) = rpc_error(
        served.http.call::<_, ExecutionWitness>("debug_executionWitness", ["0x9"]).await,
    )?;
    assert_eq!((code, message.as_str()), (-32001, "block not found: 0x9"));
    Ok(())
}

/// The guard replaces the witness methods only on transports that serve `debug`: a transport
/// without the namespace still has no witness method at all.
#[tokio::test]
async fn test_witness_guard_follows_debug_selection() -> eyre::Result<()> {
    let tmp_dir = TempDir::new()?;
    let task_manager = TaskManager::default();
    let served = witness_chain(&task_manager, &tmp_dir)?;

    for method in ["debug_executionWitness", "debug_executionWitnessByBlockHash"] {
        assert!(served.http.method(method).is_some(), "http serves debug: {method}");
        assert!(served.ws.method(method).is_none(), "ws serves eth only: {method}");
    }
    Ok(())
}
