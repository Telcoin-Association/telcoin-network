//! Regression coverage for operator transaction-pool settings (issue #1340).

use super::*;
use crate::{test_utils::TransactionFactory, RethChainSpec, RethEnv};
use clap::Parser;
use reth_transaction_pool::{error::PoolErrorKind, TransactionEvent};
use tempfile::TempDir;
use tn_types::{
    test_genesis, Bytes, Encodable2718 as _, GenesisAccount, TaskManager, MIN_PROTOCOL_BASE_FEE,
};

/// A fee cap 100 wei above [`MIN_PROTOCOL_BASE_FEE`], so admission turns on the setting under
/// test and never on the pool's fee floor.
const FEE_CAP: u128 = MIN_PROTOCOL_BASE_FEE as u128 + 100;

/// Parse the same flattened reth arguments used by TN's node command.
#[derive(Parser)]
struct PoolArgs {
    /// Operator settings delivered to the production pool constructor.
    #[command(flatten)]
    txpool: reth_node_core::args::TxPoolArgs,
}

/// Construct the production pool over funded accounts, retaining its backing environment.
fn configured_pool(
    senders: &[Address],
    directory: &TempDir,
    tasks: &TaskManager,
    args: &[&str],
) -> eyre::Result<(RethEnv, WorkerTxPool)> {
    let genesis = test_genesis().extend_accounts(
        senders.iter().map(|sender| (*sender, GenesisAccount::default().with_balance(U256::MAX))),
    );
    let env = RethEnv::new_for_temp_chain(Arc::new(genesis.into()), directory.path(), tasks, None)?;
    let mut config = env.node_config().clone();
    config.txpool = PoolArgs::try_parse_from(args)?.txpool;
    WorkerTxPool::new(
        &config,
        env.get_task_spawner(),
        env.blockchain_provider(),
        env.evm_config(),
        BaseFeeContainer::default(),
    )
    .map(|pool| (env, pool))
}

/// Create a valid transfer whose gas, fee and input exercise admission or parking policy.
fn transaction(
    factory: &mut TransactionFactory,
    gas_limit: u64,
    max_fee: u128,
    input: Bytes,
) -> eyre::Result<EthPooledTransaction> {
    let chain: Arc<RethChainSpec> = Arc::new(test_genesis().into());
    let signed = factory.create_eip1559(
        chain,
        Some(gas_limit),
        max_fee,
        Some(Address::ZERO),
        U256::ZERO,
        input,
    );
    recover_pooled_transaction(&signed.encoded_2718())
}

/// A parsed byte limit reaches the validator, including the exact encoded-size boundary.
#[tokio::test]
async fn byte_limit_reaches_validator() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut factory = TransactionFactory::new();
    let exact = transaction(&mut factory, 100_000, FEE_CAP, Bytes::new())?;
    let limit = exact.encoded_length();
    let limit_arg = limit.to_string();
    let (_env, pool) = configured_pool(
        &[factory.address()],
        &directory,
        &tasks,
        &["tn", "--txpool.max-tx-input-bytes", &limit_arg],
    )?;
    pool.0.add_transaction(TransactionOrigin::External, exact).await?;
    let oversized = transaction(&mut factory, 100_000, FEE_CAP, Bytes::from(vec![1; 256]))?;
    let result = pool.0.add_transaction(TransactionOrigin::External, oversized).await;
    assert!(matches!(result, Err(PoolError {
        kind: PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::OversizedData {
            limit: actual, ..
        }), ..
    }) if actual == limit));
    Ok(())
}

/// The per-transaction gas setting accepts the boundary and rejects one gas above it.
#[tokio::test]
async fn gas_limit_reaches_validator() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut factory = TransactionFactory::new();
    let (_env, pool) = configured_pool(
        &[factory.address()],
        &directory,
        &tasks,
        &["tn", "--txpool.max-tx-gas", "21000"],
    )?;
    let exact = transaction(&mut factory, 21_000, FEE_CAP, Bytes::new())?;
    pool.0.add_transaction(TransactionOrigin::External, exact).await?;
    let oversized = transaction(&mut factory, 21_001, FEE_CAP, Bytes::new())?;
    let result = pool.0.add_transaction(TransactionOrigin::External, oversized).await;
    assert!(matches!(
        result,
        Err(PoolError {
            kind: PoolErrorKind::InvalidTransaction(
                InvalidPoolTransactionError::MaxTxGasLimitExceeded(21_001, 21_000)
            ),
            ..
        })
    ));
    Ok(())
}

/// With `--txpool.minimal-protocol-fee` absent, the production pool enforces
/// [`MIN_PROTOCOL_BASE_FEE`], the default that [`crate::init_reth_defaults`] seeds for the flag:
/// a fee cap one wei below it is refused at insertion and the same transaction at it is accepted.
#[tokio::test]
async fn absent_minimal_protocol_fee_floors_the_pool_at_min_protocol_base_fee() -> eyre::Result<()>
{
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut factory = TransactionFactory::new();
    let (_env, pool) = configured_pool(&[factory.address()], &directory, &tasks, &["tn"])?;
    assert_eq!(pool.0.config().minimal_protocol_basefee, MIN_PROTOCOL_BASE_FEE);
    let floor = u128::from(MIN_PROTOCOL_BASE_FEE);
    let below = transaction(&mut factory, 21_000, floor - 1, Bytes::new())?;
    let result = pool.0.add_transaction(TransactionOrigin::External, below).await;
    assert!(matches!(
        result,
        Err(PoolError { kind: PoolErrorKind::FeeCapBelowMinimumProtocolFeeCap(fee_cap), .. })
            if fee_cap == floor - 1
    ));
    factory.set_nonce(0);
    let at_floor = transaction(&mut factory, 21_000, floor, Bytes::new())?;
    pool.0.add_transaction(TransactionOrigin::External, at_floor).await?;
    Ok(())
}

/// An unsupported fee floor fails pool construction with an actionable startup error.
#[tokio::test]
async fn priority_fee_is_rejected_at_startup() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let result =
        configured_pool(&[], &directory, &tasks, &["tn", "--txpool.minimum-priority-fee", "1"]);
    assert_eq!(
        result.err().and_then(|error| error.downcast::<TxPoolConfigError>().ok()),
        Some(TxPoolConfigError::MinimumPriorityFee)
    );
    Ok(())
}

/// A pool cannot admit transactions larger than any supported epoch's batch limit.
#[tokio::test]
async fn byte_limit_cannot_exceed_batch_limit() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let maximum = min_batch_size();
    let configured = maximum + 1;
    let limit_arg = configured.to_string();
    let result = configured_pool(
        &[],
        &directory,
        &tasks,
        &["tn", "--txpool.max-tx-input-bytes", &limit_arg],
    );
    assert_eq!(
        result.err().and_then(|error| error.downcast::<TxPoolConfigError>().ok()),
        Some(TxPoolConfigError::InputLimitExceedsBatch { configured, maximum })
    );
    let boundary_directory = TempDir::new()?;
    let limit_arg = maximum.to_string();
    configured_pool(
        &[],
        &boundary_directory,
        &tasks,
        &["tn", "--txpool.max-tx-input-bytes", &limit_arg],
    )
    .map(|_| ())
}

/// Expiry covers nonce gaps and underpriced transactions, while pending transfers survive.
#[tokio::test]
async fn lifetime_expires_parked_transactions_only() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut factory = TransactionFactory::new();
    let mut underpriced = TransactionFactory::new_random();
    let (_env, pool) = configured_pool(
        &[factory.address(), underpriced.address()],
        &directory,
        &tasks,
        &["tn", "--txpool.lifetime", "60"],
    )?;
    // The parked transaction pays the floor, the lowest fee cap the pool admits, which is below
    // the pending base fee.
    let floor = u128::from(MIN_PROTOCOL_BASE_FEE);
    let mut info = pool.0.block_info();
    info.pending_basefee = MIN_PROTOCOL_BASE_FEE + 50;
    pool.0.set_block_info(info);
    let pending = transaction(&mut factory, 21_000, floor + 100, Bytes::new())?;
    let pending_hash = pool.0.add_transaction(TransactionOrigin::External, pending).await?.hash;
    factory.set_nonce(2);
    let queued = transaction(&mut factory, 21_000, floor + 100, Bytes::new())?;
    let queued_hash = pool.0.add_transaction(TransactionOrigin::External, queued).await?.hash;
    let basefee = transaction(&mut underpriced, 21_000, floor, Bytes::new())?;
    let basefee_hash = pool.0.add_transaction(TransactionOrigin::External, basefee).await?.hash;
    assert_eq!(pool.pool_size().pending, 1);
    assert_eq!(pool.pool_size().queued, 1);
    assert_eq!(pool.pool_size().basefee, 1);
    let queued_tx =
        pool.get(&queued_hash).ok_or_else(|| eyre::eyre!("queued transaction missing"))?;
    let basefee_tx =
        pool.get(&basefee_hash).ok_or_else(|| eyre::eyre!("basefee transaction missing"))?;
    pool.evict_stale_transactions(queued_tx.timestamp + Duration::from_secs(59));
    assert!(pool.get(&queued_hash).is_some());
    pool.evict_stale_transactions(queued_tx.timestamp + Duration::from_secs(60));
    assert!(pool.get(&queued_hash).is_none());
    pool.evict_stale_transactions(basefee_tx.timestamp + Duration::from_secs(60));
    assert!(pool.get(&basefee_hash).is_none());
    assert!(pool.get(&pending_hash).is_some());
    Ok(())
}

/// The local origin retains reth's expiry exemption unless nolocals is set. The private origin
/// does not: on TN it marks a `--forward-txs-mirror` copy, which must expire with the lifetime.
#[tokio::test]
async fn lifetime_honors_local_exemptions() -> eyre::Result<()> {
    use futures::TryStreamExt as _;

    // (origin, --txpool.nolocals, expires)
    futures::stream::iter([
        (TransactionOrigin::Local, false, false),
        (TransactionOrigin::Private, false, true),
        (TransactionOrigin::Local, true, true),
        (TransactionOrigin::Private, true, true),
    ])
    .map(Ok)
    .try_for_each(|(origin, no_exemptions, expires)| async move {
        let directory = TempDir::new()?;
        let tasks = TaskManager::default();
        let mut factory = TransactionFactory::new();
        factory.set_nonce(1);
        let args: &[&str] = if no_exemptions {
            &["tn", "--txpool.lifetime", "60", "--txpool.nolocals"]
        } else {
            &["tn", "--txpool.lifetime", "60"]
        };
        let (_env, pool) = configured_pool(&[factory.address()], &directory, &tasks, args)?;
        let tx = transaction(&mut factory, 21_000, FEE_CAP, Bytes::new())?;
        let hash = pool.0.add_transaction(origin, tx).await?.hash;
        assert_eq!(pool.pool_size().queued, 1);
        let pooled = pool.get(&hash).ok_or_else(|| eyre::eyre!("queued transaction missing"))?;
        pool.evict_stale_transactions(pooled.timestamp + Duration::from_secs(60));
        assert_eq!(pool.get(&hash).is_none(), expires, "{origin:?}, nolocals {no_exemptions}");
        Ok::<_, eyre::Report>(())
    })
    .await
}

/// A pending `--forward-txs-mirror` copy expires with the lifetime too, unlike a pending
/// external transaction: the batch builder never packs it, so a copy the validator dropped would
/// otherwise stay pending and keep raising this node's `pending` nonce for its sender.
#[tokio::test]
async fn lifetime_expires_pending_private_transactions() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut mirrored = TransactionFactory::new();
    let mut external = TransactionFactory::new_random();
    let (_env, pool) = configured_pool(
        &[mirrored.address(), external.address()],
        &directory,
        &tasks,
        &["tn", "--txpool.lifetime", "60"],
    )?;
    let private = transaction(&mut mirrored, 21_000, FEE_CAP, Bytes::new())?;
    let private_hash = pool.0.add_transaction(TransactionOrigin::Private, private).await?.hash;
    let other = transaction(&mut external, 21_000, FEE_CAP, Bytes::new())?;
    let other_hash = pool.0.add_transaction(TransactionOrigin::External, other).await?.hash;
    assert_eq!(pool.pool_size().pending, 2);
    let private_tx =
        pool.get(&private_hash).ok_or_else(|| eyre::eyre!("private transaction missing"))?;

    pool.evict_stale_transactions(private_tx.timestamp + Duration::from_secs(59));
    assert!(pool.get(&private_hash).is_some());
    pool.evict_stale_transactions(private_tx.timestamp + Duration::from_secs(60));
    assert!(pool.get(&private_hash).is_none());
    assert!(pool.get(&other_hash).is_some());
    Ok(())
}

/// A zero lifetime expires on a timer without canonical notifications or wall-clock sleeps.
///
/// Reth's validation services are long-lived blocking tasks, which inhibit Tokio's paused
/// clock auto-advance. Keep time running so both expiry and the failure timeout can fire.
#[tokio::test]
async fn lifetime_timer_runs_on_an_idle_chain() -> eyre::Result<()> {
    let directory = TempDir::new()?;
    let tasks = TaskManager::default();
    let mut factory = TransactionFactory::new();
    factory.set_nonce(1);
    let (_env, pool) = configured_pool(
        &[factory.address()],
        &directory,
        &tasks,
        &["tn", "--txpool.lifetime", "0"],
    )?;
    let tx = transaction(&mut factory, 21_000, FEE_CAP, Bytes::new())?;
    tokio::time::timeout(Duration::from_secs(10), async {
        let events = pool.0.add_transaction_and_subscribe(TransactionOrigin::External, tx).await?;
        let discarded = events
            .filter(|event| futures::future::ready(matches!(event, TransactionEvent::Discarded)));
        tokio::pin!(discarded);
        assert!(matches!(discarded.next().await, Some(TransactionEvent::Discarded)));
        assert_eq!(pool.pool_size().queued, 0);
        Ok::<_, eyre::Report>(())
    })
    .await?
}
