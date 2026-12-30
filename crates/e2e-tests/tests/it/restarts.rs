//! E2e tests for nodes crashing and rejoining and active network.

use super::common::{kill_child, ProcessGuard};
use crate::common::{
    address_from_word, advertise_worker_rpc, assert_epoch_records_verify,
    assert_nodes_agree_on_commit_times, call_rpc, current_epoch, epoch_seconds_remaining,
    fetch_verified_epoch_record, get_balance, get_balance_above_with_retry, get_block,
    get_block_number, get_key, get_latest_consensus_header_number, get_node_info, get_node_mode,
    get_positive_balance_with_retry, log_field, log_line_matches, network_advancing,
    node_log_lines, node_log_path, plain_log_lines, scrape_metric_value, scrape_metrics,
    send_and_confirm, send_tel, start_observer, start_validator, start_validator_with_args,
    start_validator_with_env, wait_for_epoch_at_least, wait_for_mid_epoch, wait_for_node_log_line,
    wait_for_node_mode, wait_for_rpc, walk_block_commit_times, EVM_TIMESTAMP_CLAMPED_SERIES,
    TEST_GAS_PRICE, WEI_PER_TEL,
};
use alloy::{primitives::utils::parse_ether, providers::ProviderBuilder};
use e2e_tests::{
    config_local_testnet, config_local_testnet_with_gc_depth,
    config_local_testnet_with_gc_depth_and_epoch_duration, NodeEndpoints, TestBinary,
};
use eyre::{Report, WrapErr as _};
use jsonrpsee::rpc_params;
use nix::{
    sys::signal::{self, Signal},
    unistd::Pid,
};
use std::{
    cell::RefCell,
    collections::BTreeSet,
    path::Path,
    process::{Child, ExitStatus},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tn_test_utils::wait_until_blocking;
use tn_types::{get_available_tcp_port, Address, Epoch, GenesisAccount, NodeMode, U256};
use tracing::{error, info};

/// Run the first part tests, broken up like this to allow more robust node shutdown.
///
/// Node 2 stays in `guard` for the whole phase, so every `Err` and every panic out of this
/// function leaves it to the caller's `kill_all` or to the guard's `Drop`. Slot 2 is empty only
/// between the deliberate stop and the restart. On success slot 2 holds the restarted node 2.
fn run_restart_tests1(
    client_urls: &[String; 4],
    guard: &mut ProcessGuard,
    bin: &'static TestBinary,
    temp_path: &Path,
    rpc_port2: u16,
    delay_secs: u64,
    test: &str,
) -> eyre::Result<()> {
    network_advancing(client_urls).inspect_err(|e| {
        error!(target: "restart-test", ?e, "failed to advance network in restart_tests1");
    })?;

    let info = get_node_info(&client_urls[0]).unwrap();
    assert_eq!(
        info.get("execution_address").unwrap(),
        "0x1111111111111111111111111111111111111111"
    );
    assert_eq!(info.get("chain_id").unwrap(), &serde_json::Value::Number(911329.into()));
    let info = get_node_info(&client_urls[1]).unwrap();
    assert_eq!(
        info.get("execution_address").unwrap(),
        "0x2222222222222222222222222222222222222222"
    );
    assert_eq!(info.get("chain_id").unwrap(), &serde_json::Value::Number(911329.into()));
    let info = get_node_info(&client_urls[2]).unwrap();
    assert_eq!(
        info.get("execution_address").unwrap(),
        "0x3333333333333333333333333333333333333333"
    );
    assert_eq!(info.get("chain_id").unwrap(), &serde_json::Value::Number(911329.into()));
    let info = get_node_info(&client_urls[3]).unwrap();
    assert_eq!(
        info.get("execution_address").unwrap(),
        "0x4444444444444444444444444444444444444444"
    );
    assert_eq!(info.get("chain_id").unwrap(), &serde_json::Value::Number(911329.into()));
    let key = get_key("test-source");
    let to_account = address_from_word("testing");

    info!(target: "restart-test", "testing blocks same first time in restart_tests1");
    test_blocks_same(client_urls)?;
    // Try once more then fail test.
    send_and_confirm(&client_urls[1], &client_urls[2], &key, to_account, 0).inspect_err(|e| {
        error!(target: "restart-test", ?e, "failed to send and confirm in restart_tests1");
    })?;

    info!(target: "restart-test", "killing child2...");
    stop_node2(guard)?;
    info!(target: "restart-test", "child2 dead :D waiting out downtime...");
    wait_for_downtime(client_urls, delay_secs)?;

    // This validator should be down now, confirm.
    if get_balance(&client_urls[2], &to_account.to_string(), 0).is_ok() {
        error!(target: "restart-test", "tests1: get_balancer worked for shutdown validator - returning error!");
        return Err(Report::msg("Validator not down!".to_string()));
    }

    info!(target: "restart-test", "restarting child2...");
    let metrics_port = get_available_tcp_port("127.0.0.1")
        .ok_or_else(|| eyre::eyre!("no metrics port available for restarted validator"))?;
    let metrics_addr = format!("127.0.0.1:{metrics_port}");
    let child2 = restart_node2(guard, bin, temp_path, rpc_port2, test, &metrics_addr)?;
    let [_, _, restarted_node, _] = client_urls;
    wait_for_restarted_rpc(child2, restarted_node, test).inspect_err(|e| {
        error!(target: "restart-test", ?e, "restarted node did not become RPC-ready");
    })?;
    // The new process's counter retains evidence of the follow/catch-up path even when the
    // transient CvvInactive mode ends before the first RPC poll. Short restarts need not sync.
    if delay_secs >= RESTART_TEST_DOWNTIME_SECS {
        wait_for_restart_catch_up(restarted_node, &metrics_addr).inspect_err(|e| {
            error!(target: "restart-test", ?e, "restarted node did not complete state sync in restart_tests1");
        })?;
    }
    let bal = get_positive_balance_with_retry(&client_urls[2], &to_account.to_string())
        .inspect_err(|e| {
            error!(target: "restart-test", ?e, "failed to get positive balance with retry in restart_tests1");
        })?;
    if 10 * WEI_PER_TEL != bal {
        error!(target: "restart-test", "tests1 after restart: 10 * WEI_PER_TEL != bal - returning error!");
        return Err(Report::msg(format!("Expected a balance of {} got {bal}!", 10 * WEI_PER_TEL)));
    }
    // Try once more then fail test.
    send_and_confirm(&client_urls[0], &client_urls[2], &key, to_account, 1).inspect_err(|e| {
        error!(target: "restart-test", ?e, "send and confirm nonce 1 failed");
    })?;

    info!(target: "restart-test", "testing blocks same again in restart_tests1");

    test_blocks_same(client_urls).inspect_err(|e| {
        error!(target: "restart-test", ?e, "test blocks same failed");
    })?;
    wait_for_node_mode(&client_urls[2], NodeMode::CvvActive).inspect_err(|e| {
        error!(target: "restart-test", ?e, "restarted validator did not rejoin active consensus");
    })
}

/// Take node 2 out of slot 2 of `guard`, then stop it gracefully.
///
/// The take comes first, so a reaped child never stays in a slot: `kill_all` and `Drop` signal
/// raw pids, and the OS can reuse the pid of a reaped child. Nothing between the take and the
/// stop can return early or panic.
fn stop_node2(guard: &mut ProcessGuard) -> eyre::Result<()> {
    let mut child2 = guard.take(2).ok_or_else(|| eyre::eyre!("missing child 2"))?;
    kill_child(&mut child2);
    Ok(())
}

/// Start node 2 again (run 2, with a metrics endpoint at `metrics_addr`) in slot 2 of `guard`,
/// and return a reference to the new child. From here the guard stops it on every exit path.
fn restart_node2<'a>(
    guard: &'a mut ProcessGuard,
    bin: &'static TestBinary,
    temp_path: &Path,
    rpc_port2: u16,
    test: &str,
    metrics_addr: &str,
) -> eyre::Result<&'a mut Child> {
    let child2 = start_validator_with_args(
        2,
        bin,
        temp_path,
        rpc_port2,
        test,
        2,
        &["--metrics", metrics_addr],
    );
    guard.replace(2, child2);
    guard.get_mut(2).ok_or_else(|| eyre::eyre!("missing restarted child 2"))
}

/// Wait for the restarted validator's RPC endpoint without spending the balance retry budget.
///
/// Use the same startup bound as `network_advancing`, and fail immediately if the child exits.
/// RPC readiness does not imply catch-up; the caller still checks balances and canonical blocks.
fn wait_for_restarted_rpc(child: &mut Child, node: &str, test: &str) -> eyre::Result<()> {
    let child = RefCell::new(child);
    let description = format!(
        "restarted validator RPC at {node} (logs: test_logs/{test}/node2-run2.log and \
         node2-run2.stderr.log)"
    );
    wait_until_blocking(Duration::from_secs(45), &description, || {
        child.try_borrow_mut()?.try_wait()?.map_or(Ok(()), |status| {
            eyre::bail!("{description}: child exited before RPC was ready: {status}")
        })?;
        let response: eyre::Result<String> =
            call_rpc(node, "eth_blockNumber", rpc_params![], 0, "restart readiness");
        Ok(response.is_ok())
    })
}

/// Run the first part tests, broken up like this to allow more robust node shutdown.
/// The node misses a transfer while offline, then must apply it during catch-up after restarting.
///
/// Node 2 stays in `guard` as in [`run_restart_tests1`]: every `Err` and every panic leaves it to
/// the caller's `kill_all` or to the guard's `Drop`. On success slot 2 holds the restarted node 2.
fn run_restart_tests_lagged1(
    client_urls: &[String; 4],
    guard: &mut ProcessGuard,
    bin: &'static TestBinary,
    temp_path: &Path,
    rpc_port2: u16,
    delay_secs: u64,
    test: &str,
) -> eyre::Result<()> {
    network_advancing(client_urls).inspect_err(|e| {
        error!(target: "restart-test", ?e, "failed to advance network in restart_tests1");
    })?;

    let key = get_key("test-source");
    let to_account = address_from_word("testing");

    info!(target: "restart-test", "testing blocks same first time in restart_tests1");
    test_blocks_same(client_urls)?;
    // Try once more then fail test.
    send_and_confirm(&client_urls[1], &client_urls[2], &key, to_account, 0).inspect_err(|e| {
        error!(target: "restart-test", ?e, "failed to send and confirm in restart_tests1");
    })?;

    // Verify the old balance before shutdown. Catch-up may apply the missed transfer before the
    // restarted node serves its first balance query.
    let bal = get_positive_balance_with_retry(&client_urls[2], &to_account.to_string())
        .inspect_err(|e| {
            error!(target: "restart-test", ?e, "failed to get balance before shutdown");
        })?;
    if 10 * WEI_PER_TEL != bal {
        return Err(Report::msg(format!("Expected a balance of {} got {bal}!", 10 * WEI_PER_TEL)));
    }

    info!(target: "restart-test", "killing child2...");
    stop_node2(guard)?;
    info!(target: "restart-test", "child2 dead :D waiting out downtime...");
    wait_for_downtime(client_urls, delay_secs)?;

    // This validator should be down now, confirm.
    if get_balance(&client_urls[2], &to_account.to_string(), 0).is_ok() {
        error!(target: "restart-test", "tests1: get_balancer worked for shutdown validator - returning error!");
        return Err(Report::msg("Validator not down!".to_string()));
    }

    let current = get_balance(&client_urls[0], &to_account.to_string(), 1)?;
    let amount = 10 * WEI_PER_TEL; // 10 TEL
    let expected = current + amount;
    send_tel(&client_urls[0], &key, to_account, amount, TEST_GAS_PRICE, 21000, 1)?;
    // Wait for the transfer to settle on the live network before restarting the lagged
    // node, so it must catch the balance up via sync. Event-driven (polls a live peer
    // until the balance lands) instead of a fixed 5s sleep.
    get_balance_above_with_retry(&client_urls[0], &to_account.to_string(), expected - 1)?;

    info!(target: "restart-test", "restarting child2...");
    let metrics_port = get_available_tcp_port("127.0.0.1")
        .ok_or_else(|| eyre::eyre!("no metrics port available for restarted validator"))?;
    let metrics_addr = format!("127.0.0.1:{metrics_port}");
    restart_node2(guard, bin, temp_path, rpc_port2, test, &metrics_addr)?;
    // Require state sync and a return to active consensus, even if catch-up finished before RPC
    // became available. Gate on the delayed downtime for parity with run_restart_tests1.
    if delay_secs >= RESTART_TEST_DOWNTIME_SECS {
        wait_for_restart_catch_up(&client_urls[2], &metrics_addr).inspect_err(|e| {
            error!(target: "restart-test", ?e, "restarted node did not complete state sync in restart_tests_lagged1");
        })?;
    }
    let bal = get_balance_above_with_retry(&client_urls[2], &to_account.to_string(), expected - 1)?;
    if expected != bal {
        error!(target: "restart-test", "{expected} != {bal} - returning error!");
        return Err(Report::msg(format!("Expected a balance of {expected} got {bal}!")));
    }
    wait_for_node_mode(&client_urls[2], NodeMode::CvvActive).inspect_err(|e| {
        error!(target: "restart-test", ?e, "lagged validator did not rejoin active consensus");
    })
}

/// Run the second part of tests, broken up like this to allow more robust node shutdown.
fn run_restart_tests2(client_urls: &[String; 4]) -> eyre::Result<()> {
    network_advancing(client_urls)?;

    // After full restart, some nodes may still be catching up consensus/execution.
    // Find the highest reported EL block and wait for all nodes to reach it
    // before comparing block hashes.
    let mut max_block = 0u64;
    for url in client_urls.iter() {
        if let Ok(n) = get_block_number(url) {
            max_block = max_block.max(n);
        }
    }
    assert!(max_block > 0, "max block is 0");
    for url in client_urls.iter() {
        wait_for_block(url, max_block)?;
    }

    test_blocks_same(client_urls)?;
    let key = get_key("test-source");
    let to_account = address_from_word("testing");
    for (i, uri) in client_urls.iter().enumerate().take(4) {
        let bal = get_positive_balance_with_retry(uri, &to_account.to_string())?;
        if 20 * WEI_PER_TEL != bal {
            return Err(Report::msg(format!(
                "Expected a balance of {} got {bal} for node {i}!",
                20 * WEI_PER_TEL
            )));
        }
    }
    let number_start = get_block_number(&client_urls[3])?;
    if let Err(e) = send_and_confirm(&client_urls[0], &client_urls[3], &key, to_account, 2) {
        let number_0 = get_block_number(&client_urls[0])?;
        let number_1 = get_block_number(&client_urls[1])?;
        let number_2 = get_block_number(&client_urls[2])?;
        let number_3 = get_block_number(&client_urls[3])?;
        if number_start == number_3 {
            return Err(eyre::eyre!(
                "Stuck on block {number_3}, other nodes {number_0}, {number_1}, {number_2}, error: {e}"
            ));
        }
        return Err(e);
    }
    test_blocks_same(client_urls)?;
    Ok(())
}

/// Wait out a restarted node's downtime, proceeding only once BOTH the wall-clock floor has
/// elapsed AND the live validators have provably advanced enough consensus rounds to push the
/// killed node outside the GC window.
///
/// A validator that misses more than `gc_depth - 10` consensus rounds during downtime is demoted
/// to `CvvInactive` and must rejoin via the follow/catch-up path rather than live consensus (see
/// the primary network handler's `outside_gc_window` check). With the restart tests' lowered
/// `gc_depth` (`RESTART_TEST_GC_DEPTH`) that threshold is `RESTART_TEST_GC_DEPTH - 10` = 15 DAG
/// rounds. The `min_secs` floor alone does not guarantee it: at the nominal ~500ms/round cadence a
/// 25s downtime spans ~50 rounds (safe), but on a loaded runner where idle rounds stretch past
/// ~1.67s/round a 25s wait covers fewer than 15 rounds, the killed node never demotes, and
/// `wait_for_restart_catch_up` times out. To close that, the delayed tests also gate on peer
/// progress: each consensus header wraps one committed sub-dag whose leader round strictly exceeds
/// its predecessor's, so a peer header-number delta of D guarantees the live DAG round climbed by
/// at least D past the kill point. Requiring `(RESTART_TEST_GC_DEPTH - 10) + 3` = 18 headers thus
/// guarantees the killed node is strictly more than 15 rounds behind (demotion fires) no matter how
/// slow CI is. Consensus headers advance on idle rounds (empty sub-dags still commit; that is why
/// this tracks the consensus chain, not the EVM block height), so the count keeps climbing
/// throughout the downtime. The time `cap` (`min_secs * 2 + 30`) fails the test if the network
/// does not make the required progress. The short rejoin test
/// (`min_secs = 2`) uses `min_round_gap = 1` and intentionally stays inside the GC window (live
/// rejoin, not demotion). Node index 2 is the killed one; 0/1/3 stay live.
fn wait_for_downtime(client_urls: &[String; 4], min_secs: u64) -> eyre::Result<()> {
    // Nodes 0/1/3 stay live (index 2 is the killed one).
    let peer_height = || peer_consensus_height(client_urls);

    let start_height = peer_height();
    let start = Instant::now();
    let floor = Duration::from_secs(min_secs);
    // Fail if a stalled network cannot establish the required gap before restart.
    let cap = Duration::from_secs(min_secs * 2 + 30);
    // Only the delayed restart tests (min_secs >= RESTART_TEST_DOWNTIME_SECS) must guarantee the
    // killed node crosses the `gc_depth - 10` demotion threshold; the short rejoin test
    // (min_secs = 2) intentionally stays inside the GC window, so a single header of progress is
    // enough to prove the network is still live. Each consensus header wraps one committed sub-dag
    // whose leader round strictly exceeds its predecessor's, so a header-number delta of D
    // guarantees the live peers' DAG round climbed by at least D past the kill point; requiring
    // `(gc_depth - 10) + 3` headers thus keeps the killed node > 15 rounds behind regardless of CI
    // cadence, with a 3-round margin absorbing kill-instant skew.
    let min_round_gap: u64 = if min_secs >= RESTART_TEST_DOWNTIME_SECS {
        (RESTART_TEST_GC_DEPTH as u64).saturating_sub(10).saturating_add(3)
    } else {
        1
    };

    loop {
        let elapsed = start.elapsed();
        let advanced = start_height
            .zip(peer_height())
            .is_some_and(|(s, now)| now >= s.saturating_add(min_round_gap));
        if elapsed >= floor && advanced {
            return Ok(());
        }
        if elapsed >= cap {
            return Err(Report::msg(format!(
                "downtime did not establish a consensus header gap of {min_round_gap}: \
                 start={start_height:?}, latest={:?}, elapsed={elapsed:?}",
                peer_height()
            )));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

/// The highest consensus header number that the peers 0/1/3 report, or `None` if none answers.
/// Index 2 is the node the restart tests stop.
fn peer_consensus_height(client_urls: &[String; 4]) -> Option<u64> {
    [&client_urls[0], &client_urls[1], &client_urls[3]]
        .into_iter()
        .filter_map(|url| get_latest_consensus_header_number(url).ok())
        .max()
}

/// Garbage-collection depth (DAG rounds) used for the delayed restart tests. Lowering it from the
/// protocol default (`MAX_GC_DEPTH = 50`) shrinks the `CvvInactive` demotion threshold
/// (`gc_depth - 10` rounds) so a killed CVV crosses it after a shorter deliberate downtime while
/// still taking the follow/catch-up path under test. Kept well above the short-rejoin test's
/// downtime (`do_restarts(2, ..)` ~= a few rounds) so that test still exercises live rejoin, not
/// demotion. `Parameters::validate` enforces only `gc_depth <= MAX_GC_DEPTH`, so this passes.
const RESTART_TEST_GC_DEPTH: u32 = 25;

/// Deliberate downtime floor (seconds) for the delayed restart tests, paired with
/// [`RESTART_TEST_GC_DEPTH`]. At the e2e cadence (~500ms/round) the demotion threshold is
/// `RESTART_TEST_GC_DEPTH - 10 = 15` rounds (~7.5s); this floor clears it with margin for slower
/// CI while cutting ~35s per test vs the previous fixed 60s floor.
const RESTART_TEST_DOWNTIME_SECS: u64 = 25;

/// Wait for a restarted CVV to apply state-sync headers and return to active consensus.
///
/// The metrics endpoint belongs to the fresh process, so its cumulative applied-header counter
/// proves this restart exercised the follow/catch-up path. Unlike the transient CvvInactive mode,
/// that evidence remains available after catch-up finishes, including before the first RPC poll.
fn wait_for_restart_catch_up(node: &str, metrics_addr: &str) -> eyre::Result<()> {
    wait_until_blocking(
        Duration::from_secs(30),
        &format!("restarted node {node} to apply state-sync headers and return to CvvActive"),
        || {
            Ok(scrape_metrics(metrics_addr).is_ok_and(|metrics| {
                get_node_mode(node).is_ok_and(|mode| restart_catch_up_complete(mode, &metrics))
            }))
        },
    )
}

/// Require both durable evidence of applied state-sync headers and current CVV participation.
fn restart_catch_up_complete(mode: NodeMode, metrics: &str) -> bool {
    mode == NodeMode::CvvActive
        && metrics.lines().any(|line| {
            let mut fields = line.split_whitespace();
            fields.next() == Some("tn_state_sync_headers_fetched_total")
                && fields
                    .next()
                    .and_then(|value| value.parse::<f64>().ok())
                    .is_some_and(|count| count.is_finite() && count > 0.0)
        })
}

/// Catch-up may finish before the first mode poll; its cumulative counter must still prove it ran.
#[test]
fn test_restart_catch_up_complete_before_first_poll() {
    let metrics = "# TYPE tn_state_sync_headers_fetched_total counter\n\
                   tn_state_sync_headers_fetched_total 18\n\
                   tn_node_mode{mode=\"cvv_inactive\"} 0\n\
                   tn_node_mode{mode=\"cvv_active\"} 1\n";
    assert!(restart_catch_up_complete(NodeMode::CvvActive, metrics));
}

/// An active node alone cannot prove the restart exercised the follow/catch-up path.
#[test]
fn test_restart_catch_up_requires_applied_headers() {
    [
        "",
        "# TYPE tn_state_sync_headers_fetched_total counter\n",
        "tn_state_sync_headers_fetched_total 0\n",
        "tn_state_sync_headers_fetched_total -1\n",
        "tn_state_sync_headers_fetched_total NaN\n",
        "tn_state_sync_headers_fetched_total inf\n",
        "tn_state_sync_headers_fetched_total invalid\n",
        "tn_state_sync_headers_fetched_total_created 18\n",
        "other_tn_state_sync_headers_fetched_total 18\n",
    ]
    .into_iter()
    .for_each(|metrics| {
        assert!(!restart_catch_up_complete(NodeMode::CvvActive, metrics), "{metrics}");
    });
}

/// Applied headers do not suffice until the restarted validator rejoins active consensus.
#[test]
fn test_restart_catch_up_requires_active_cvv() {
    [NodeMode::CvvInactive, NodeMode::Observer].into_iter().for_each(|mode| {
        assert!(!restart_catch_up_complete(mode, "tn_state_sync_headers_fetched_total 18\n"));
    });
}

/// How [`do_restarts`] stops the committee between phase 1 and the cold restart of phase 2.
#[derive(Clone, Copy, Debug)]
enum Phase1Stop {
    /// One `kill_all` stops all four nodes in parallel. Phase 2 restarts four nodes that stopped
    /// together.
    Together,
    /// Node 2 stops first, and 0/1/3 commit at least one more consensus header before they stop.
    /// Phase 2 then cold-restarts a committee with one member behind (inside the GC window) and
    /// asserts that node 2 reaches the consensus height its peers had at the stop.
    Node2First,
}

/// Run the restart scenario. Phase 1 stops node 2, waits out `delay` seconds and restarts it
/// (`lagged`: node 2 misses a transfer while it is down). Then all four nodes stop, as `stop`
/// says, and phase 2 restarts all four from their datadirs.
///
/// All four validators stay in one [`ProcessGuard`] for both phases, so no exit from phase 1 (an
/// `Err` or a panic) leaves a validator process running.
fn do_restarts(delay: u64, lagged: bool, stop: Phase1Stop, test: &str) -> eyre::Result<()> {
    info!(target: "restart-test", "do_restarts, delay: {delay}");
    let tmp_guard = tempfile::TempDir::new().expect("tempdir is okay");
    let temp_path = tmp_guard.path().to_path_buf();
    {
        // Restart tests use a lowered garbage-collection depth so a killed CVV crosses the
        // `CvvInactive` demotion threshold (`gc_depth - 10` DAG rounds) after a shorter downtime,
        // exercising the follow/catch-up path without the full default-`gc_depth` wait. See
        // `wait_for_downtime` for the floor that pairs with this.
        config_local_testnet_with_gc_depth(
            &temp_path,
            Some("restart_test".to_string()),
            None,
            Some(RESTART_TEST_GC_DEPTH),
        )
        .expect("failed to config");
    }
    let bin = e2e_tests::get_telcoin_network_binary();
    let mut guard = ProcessGuard::empty();
    let mut client_urls = [
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
    ];
    let mut rpc_ports: [u16; 4] = [0, 0, 0, 0];
    for i in 0..4 {
        let rpc_port = get_available_tcp_port("127.0.0.1")
            .expect("Failed to get an ephemeral rpc port for child!");
        rpc_ports[i] = rpc_port;
        client_urls[i].push_str(&format!(":{rpc_port}"));
        guard.push(start_validator(i, bin, &temp_path, rpc_port, test, 0));
    }

    // Node 2 stays in the guard for all of phase 1, so the guard stops it on every exit path.
    info!(target: "restart-test", "Running restart tests 1");
    let res1 = if lagged {
        run_restart_tests_lagged1(
            &client_urls,
            &mut guard,
            bin,
            &temp_path,
            rpc_ports[2],
            delay,
            test,
        )
    } else {
        run_restart_tests1(&client_urls, &mut guard, bin, &temp_path, rpc_ports[2], delay, test)
    };
    info!(target: "restart-test", "Ran restart tests 1: {res1:?}");
    let res1 = match stop {
        // The restarted node 2 stays in slot 2: `kill_all` below stops all four nodes in parallel
        // under one wait.
        Phase1Stop::Together => res1,
        // On success, stop the restarted node 2 alone first, so 0/1/3 commit past it before
        // `kill_all` stops them. `stop_node2` takes it out of its slot first, so `kill_all` below
        // does not signal its reaped pid.
        Phase1Stop::Node2First => res1.and_then(|()| stop_node2(&mut guard)),
    };
    let is_ok = res1.is_ok();
    let assert_str = res1.map_or_else(
        |err| {
            tracing::error!(target: "restart-test", "Got error: {err}");
            err.to_string()
        },
        |()| String::new(),
    );

    // `Node2First`: wait until the peers commit at least one more consensus header while node 2
    // is down (`min_round_gap = 1`), then keep their height. Phase 2 asserts node 2 reaches it.
    let node2_catch_up_height = match stop {
        Phase1Stop::Together => None,
        Phase1Stop::Node2First => is_ok
            .then(|| {
                wait_for_downtime(&client_urls, 2)?;
                peer_consensus_height(&client_urls)
                    .ok_or_else(|| Report::msg("no peer reported a consensus height"))
            })
            .transpose()?,
    };

    // Stop every node gracefully, so phase 2 restarts from a clean shutdown. With `Together` this
    // stops all four, and phase 2 restarts four nodes that stopped together. With `Node2First` it
    // stops 0/1/3 after node 2, and phase 2 starts with node 2 behind. After a phase 1 error slot 2
    // still holds node 2 (the original or the restarted process), so this stops it too, unless
    // phase 1 failed while node 2 was down and its slot was empty.
    guard.kill_all();

    // Make sure we shutdown nodes even if an error in first testing.
    assert!(is_ok, "Phase 1 failed: {assert_str}. Check logs in test_logs/{test}/");
    let to_account = address_from_word("testing");
    // These nodes are all shut down, so a dead connection is expected: use retries = 0 so a
    // known-down node fails immediately instead of burning ~5s of retries per check.
    assert!(get_balance(&client_urls[0], &to_account.to_string(), 0).is_err());
    assert!(get_balance(&client_urls[1], &to_account.to_string(), 0).is_err());
    assert!(get_balance(&client_urls[2], &to_account.to_string(), 0).is_err());
    assert!(get_balance(&client_urls[3], &to_account.to_string(), 0).is_err());

    info!(target: "restart-test", "all nodes shutdown...restarting network");
    // Restart network
    for (i, &rpc_port) in rpc_ports.iter().enumerate() {
        guard.replace(i, start_validator(i, bin, &temp_path, rpc_port, test, 3));
    }

    info!(target: "restart-test", "Running restart tests 2");
    let res2 = run_restart_tests2(&client_urls).and_then(|()| {
        // `Node2First`: node 2 restarted behind its peers and must reach their height at the stop.
        node2_catch_up_height
            .map_or(Ok(()), |height| wait_for_consensus_height(&client_urls[2], height))
    });
    info!(target: "restart-test", "Ran restart tests 2: {res2:?}");

    // Success-path teardown: SIGKILL and reap after the last assert. On `Err` the guard drops
    // into the graceful `kill_all`, so the nodes still stop cleanly and their logs stay complete.
    res2.inspect(|_| guard.finish())
}

/// Test a restart case with a short delay, the stopped node should rejoin consensus.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restartstt() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    do_restarts(2, false, Phase1Stop::Together, "restarts")
}

/// Wait for `node` to reach at least `target_block`, polling every second for up to 60 seconds.
fn wait_for_block(node: &str, target_block: u64) -> eyre::Result<()> {
    wait_until_blocking(
        Duration::from_secs(60),
        &format!("node {node} to reach block {target_block}"),
        || Ok(get_block_number(node).map(|n| n >= target_block).unwrap_or(false)),
    )?;
    Ok(())
}

/// Wait for `node` to reach at least consensus height `height`, polling for up to 60 seconds.
fn wait_for_consensus_height(node: &str, height: u64) -> eyre::Result<()> {
    wait_until_blocking(
        Duration::from_secs(60),
        &format!("node {node} to reach consensus height {height}"),
        || Ok(get_latest_consensus_header_number(node).is_ok_and(|n| n >= height)),
    )
}

/// Run some test to make sure an observer is participating in the network.
fn run_observer_tests(client_urls: &[String; 4], obs_url: &str) -> eyre::Result<()> {
    network_advancing(client_urls)?;
    // The observer may still be syncing startup epoch records after the validators are ready.
    wait_until_blocking(Duration::from_secs(45), "observer RPC ready", || {
        // A single block-number request avoids the block-fetch helper's nested retries.
        Ok(call_rpc::<String, _, _>(obs_url, "eth_blockNumber", rpc_params![], 0, "readiness")
            .is_ok())
    })?;
    client_urls.iter().try_for_each(|url| wait_for_node_mode(url, NodeMode::CvvActive))?;
    wait_for_node_mode(obs_url, NodeMode::Observer)?;

    let key = get_key("test-source");
    let to_account = address_from_word("testing");

    test_blocks_same(client_urls)?;
    // Establish live consensus and observer execution before testing forwarding. RPC can be
    // available while the observer is still starting its worker and synchronizing with peers.
    send_and_confirm(&client_urls[0], obs_url, &key, to_account, 0)
        .wrap_err("validator transfer did not execute on the observer")?;

    // Send to observer, validator confirms. Repeat with the next nonce below.
    send_and_confirm(obs_url, &client_urls[3], &key, to_account, 1)
        .wrap_err("first observer-forwarded transfer did not execute on the validator")?;

    // Wait for the observer to sync the second transaction's block before reading
    // its baseline balance. client_urls[3] confirmed the second tx, so use its
    // block height as the sync target.
    let target_block = get_block_number(&client_urls[3])?;
    wait_for_block(obs_url, target_block)?;

    send_and_confirm(obs_url, &client_urls[2], &key, to_account, 2)
        .wrap_err("second observer-forwarded transfer did not execute on the validator")?;
    let target_block = get_block_number(&client_urls[2])?;
    wait_for_block(obs_url, target_block)?;

    test_blocks_same(client_urls)?;
    Ok(())
}

/// Test an observer node can submit txns.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_observer() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    info!(target: "restart-test", "do_restarts_observer");
    let tmp_guard = tempfile::TempDir::new().expect("tempdir is okay");
    let temp_path = tmp_guard.path().to_path_buf();
    {
        config_local_testnet(&temp_path, Some("restart_test".to_string()), None)
            .expect("failed to config");
    }
    let bin = e2e_tests::get_telcoin_network_binary();
    let mut guard = ProcessGuard::empty();
    let mut client_urls = [
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
    ];
    for (i, url) in client_urls.iter_mut().enumerate() {
        let rpc_port = get_available_tcp_port("127.0.0.1")
            .expect("Failed to get an ephemeral rpc port for child!");
        url.push_str(&format!(":{rpc_port}"));
        // The observer forwards accepted txns to the committee's advertised RPC
        // endpoints; without this each seal is refused with NotValidator and the txns
        // stay pending in the observer's pool until an endpoint is discoverable.
        advertise_worker_rpc(&temp_path, i, rpc_port)?;
        guard.push(start_validator(i, bin, &temp_path, rpc_port, "observer", 0));
    }
    let obs_rpc_port = get_available_tcp_port("127.0.0.1")
        .expect("Failed to get an ephemeral rpc port for child!");
    let obs_url = format!("http://127.0.0.1:{obs_rpc_port}");
    guard.push(start_observer(4, bin, &temp_path, obs_rpc_port, "observer", 0));

    // Success-path teardown: SIGKILL and reap after the last assert. On `Err` the guard drops
    // into the graceful `kill_all`, so the nodes still stop cleanly and their logs stay complete.
    run_observer_tests(&client_urls, &obs_url).inspect(|_| guard.finish())
}

/// Test a restart case with a long delay, the stopped node should not rejoin consensus but follow
/// the consensus chain. Phase 1 ends with node 2 stopped first, so phase 2 cold-restarts the
/// committee with node 2 behind and checks that it catches up.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_delayed() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    do_restarts(RESTART_TEST_DOWNTIME_SECS, false, Phase1Stop::Node2First, "restarts_delayed")
}

/// Test a restart case with a long delay, the stopped node should not rejoin consensus but follow
/// the consensus chain.  Lag the restarted validator.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_lagged_delayed() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    do_restarts(RESTART_TEST_DOWNTIME_SECS, true, Phase1Stop::Together, "restarts_lagged_delayed")
}

/// The epoch whose close every validator stops inside in
/// [`test_restarts_cohort_exits_in_epoch_boundary_window`].
///
/// Late enough that all four validators serve RPC long before it closes, which with
/// [`BOUNDARY_WINDOW_EPOCH_SECS`] epochs comes about 35 s after genesis, and that the records the
/// rebuilt one chains on are already certified.
const BOUNDARY_WINDOW_EPOCH: Epoch = 6;

/// Epoch duration (seconds) for [`test_restarts_cohort_exits_in_epoch_boundary_window`], short
/// enough that the cohort reaches [`BOUNDARY_WINDOW_EPOCH`] and closes two more epochs within the
/// test budget.
const BOUNDARY_WINDOW_EPOCH_SECS: u32 = 5;

/// How long a node gets to serve each certified epoch record. Certificates take a fixed
/// quorum-voting time that does not shrink with 5 s epochs, so this keeps the 60 s floor the
/// epoch tests use.
const BOUNDARY_WINDOW_RECORD_SECS: u64 = 60;

/// How long the cohort restarted from the boundary window gets to reach epoch
/// [`BOUNDARY_WINDOW_EPOCH`] + 2: 24 epochs' worth for two closes.
const BOUNDARY_WINDOW_RECOVERY_SECS: u64 = 120;

/// Epoch duration (seconds) for [`test_restarts_cohort_exits_in_epoch_zero_boundary_window`]. The
/// hook stops every validator at epoch 0's close, so epoch 0 must last until all four serve RPC
/// and the test has seen epoch 0 on validator-1, both from a cold boot. 40 s leaves room for a
/// loaded runner, and a slower boot fails loudly on the `already in epoch` check.
const EPOCH_ZERO_WINDOW_SECS: u32 = 40;

/// How long the cohort restarted from epoch 0's boundary window gets to reach epoch 2: six epochs'
/// worth for two closes.
const EPOCH_ZERO_WINDOW_RECOVERY_SECS: u64 = 240;

/// The test-utils hook that stops a node at the live close of the named epoch, after the closing
/// block is executed and before the epoch record is written (`tn_types::test_hooks`).
const EXIT_BEFORE_EPOCH_RECORD_ENV: &str = "TN_TEST_EXIT_BEFORE_EPOCH_RECORD";

/// The warn line, with field `epoch`, a node logs as [`EXIT_BEFORE_EPOCH_RECORD_ENV`] stops it.
const EXIT_HOOK_LOG: &str = "test hook: exiting before the epoch record is written";

/// The test-utils hook that stops a node at the live close of the named epoch, after the epoch
/// record is written and before the state export and the epoch tables clear
/// (`tn_types::test_hooks`).
const EXIT_AFTER_EPOCH_RECORD_ENV: &str = "TN_TEST_EXIT_AFTER_EPOCH_RECORD";

/// The warn line, with field `epoch`, a node logs as [`EXIT_AFTER_EPOCH_RECORD_ENV`] stops it.
const EXIT_AFTER_HOOK_LOG: &str = "test hook: exiting after the epoch record is written";

/// The warn line, with fields `table`, `stale_epoch` and `current_epoch`, a restarted node logs
/// when the previous epoch's record is present but the epoch tables still hold rows of an older
/// epoch, before it clears them.
const STALE_TABLES_CLEAR_LOG: &str =
    "epoch record present but the consensus db tables still hold rows of an older epoch \
     (killed between the record write and the tables clear); clearing them";

/// The warn line, with fields `previous_epoch` and `current_epoch`, a restarted node logs when
/// the previous epoch's record is missing and it rebuilds the record from the closing block.
const REDERIVE_LOG: &str = "re-deriving it locally";

/// The info line, with the same fields as [`REDERIVE_LOG`], logged once the rebuilt record is
/// written and before the previous epoch's consensus tables are cleared.
const RECORD_CLEAR_LOG: &str =
    "re-derived epoch record written - clearing the previous epoch's consensus db tables";

/// The prefix of the line an epoch's primary logs after it rebuilds its DAG from the certificate
/// store: `Dag is restored and contains <N> certs for <R> rounds`.
const DAG_RESTORED_LOG: &str = "Dag is restored and contains";

/// The warn line a proposer logs when it drops parent certificates from another epoch.
const FOREIGN_PARENTS_LOG: &str = "ignoring parent certificates from another epoch";

/// The error peers answer a vote request with when the header's parents are from another epoch.
const INVALID_EPOCH_LOG: &str = "Invalid epoch";

/// The test-utils hook that fails a node's peer-record store once the named epoch's tasks are
/// running (`tn_types::test_hooks::fail_store_at_epoch`).
const FAIL_STORE_AT_EPOCH_ENV: &str = "TN_TEST_FAIL_STORE_AT_EPOCH";

/// The warn line, with field `epoch`, a node logs as [`FAIL_STORE_AT_EPOCH_ENV`] fails its store.
const FAIL_STORE_HOOK_LOG: &str = "test hook: failed the peer-record store";

/// The error `run_epoch` stops the node with when a consensus store latches a failure mid-epoch
/// (`store_failure`).
const STORE_FAILED_LOG: &str =
    "a consensus store can no longer make writes durable; stopping the node";

/// The store [`STORE_FAILED_LOG`] names when the peer-record store failed: the consensus DB's
/// kad environment.
const KAD_STORE_FAILED_LOG: &str = "the kad environment failed";

/// The tail of the error the end-of-epoch check stops the node with when a store failed
/// (`ensure_stores_durable`).
const ENSURE_DURABLE_LOG: &str = "can no longer make writes durable; stopping the node (a restart";

/// The info line a node logs once it closed an epoch at the boundary.
const BOUNDARY_SUCCESS_LOG: &str = "epoch boundary success";

/// The epoch whose run [`test_restarts_store_failure_stops_the_node_mid_epoch`] fails a store in:
/// early, so the test stays short, and past the epochs in which a node may still be starting up.
const STORE_FAILURE_EPOCH: Epoch = 3;

/// Epoch duration (seconds) for [`test_restarts_store_failure_stops_the_node_mid_epoch`].
const STORE_FAILURE_EPOCH_SECS: u32 = 5;

/// A window of a live epoch close that [`restarts_cohort_in_epoch_boundary_window`] stops every
/// validator inside, through the test-utils hook that stops a node there.
struct BoundaryWindow {
    /// The hook's environment variable, set to the epoch whose close the node stops in.
    env: &'static str,
    /// The warn line, with field `epoch`, a node logs as the hook stops it.
    hook_log: &'static str,
    /// The test's name for its temp dir and `test_logs/<name>/`. Short on purpose: node IPC socket
    /// paths are built under the temp dir.
    name: &'static str,
    /// Whether the restart finds the record missing and rebuilds it, rather than finding it
    /// written and the epoch tables stale.
    rebuilds_record: bool,
    /// The epoch whose close every validator stops in.
    epoch: Epoch,
    /// The epoch duration in seconds.
    epoch_secs: u32,
    /// How long the restarted cohort gets to reach `epoch` + 2.
    recovery_secs: u64,
}

/// After the closing block is executed and before the epoch record is written.
const BEFORE_EPOCH_RECORD: BoundaryWindow = BoundaryWindow {
    env: EXIT_BEFORE_EPOCH_RECORD_ENV,
    hook_log: EXIT_HOOK_LOG,
    name: "boundary",
    rebuilds_record: true,
    epoch: BOUNDARY_WINDOW_EPOCH,
    epoch_secs: BOUNDARY_WINDOW_EPOCH_SECS,
    recovery_secs: BOUNDARY_WINDOW_RECOVERY_SECS,
};

/// After the epoch record is written and before the epoch tables are cleared.
const AFTER_EPOCH_RECORD: BoundaryWindow = BoundaryWindow {
    env: EXIT_AFTER_EPOCH_RECORD_ENV,
    hook_log: EXIT_AFTER_HOOK_LOG,
    name: "recorded",
    rebuilds_record: false,
    epoch: BOUNDARY_WINDOW_EPOCH,
    epoch_secs: BOUNDARY_WINDOW_EPOCH_SECS,
    recovery_secs: BOUNDARY_WINDOW_RECOVERY_SECS,
};

/// After epoch 0's closing block is executed and before record 0 is written.
const BEFORE_EPOCH_ZERO_RECORD: BoundaryWindow = BoundaryWindow {
    env: EXIT_BEFORE_EPOCH_RECORD_ENV,
    hook_log: EXIT_HOOK_LOG,
    name: "boundary0",
    rebuilds_record: true,
    epoch: 0,
    epoch_secs: EPOCH_ZERO_WINDOW_SECS,
    recovery_secs: EPOCH_ZERO_WINDOW_RECOVERY_SECS,
};

/// Stop the whole cohort inside the epoch-boundary window, restart it on its own datadirs, and
/// require the network to keep closing epochs.
///
/// The window is the part of a live epoch close after the engine has executed the closing block
/// and made it canonical, and before the epoch's record is durable. The chain has entered the next
/// epoch, but the record of the closed one is not written, and neither is the clear of that
/// epoch's consensus tables that always follows the record write. It lasts about 200 ms per
/// boundary. A node restarted from it finds the record missing and rebuilds it from the closing
/// block.
///
/// Before the fix that rebuild wrote the record but never cleared the tables. The new epoch's
/// primary reloaded the old epoch's certificates into its DAG (66 certificates over 22 rounds in
/// the run that found it) and proposed a round-22 header in the new epoch with the old epoch's
/// round-21 certificates as parents. Every peer refused to vote on it ("Invalid epoch. Peer
/// proposed epoch 8, but expected 9") and refused the honest round-1 headers as too old. With at
/// least two of the four validators restarted from inside the window, no certificate of the new
/// epoch could form and the network halted for good with all four up. When a round-1 header of the
/// new epoch got certified anyway, its certificate met the reloaded round-1 certificate of the same
/// author, and a node holding both stopped on "equivocates with earlier certificate": in one run of
/// this test against the binary without the fix, three of the four exited that way.
///
/// A SIGTERM lands in a 200 ms window only by luck, so every validator runs with
/// [`EXIT_BEFORE_EPOCH_RECORD_ENV`] set to [`BOUNDARY_WINDOW_EPOCH`] (E = 6). The hook stops each
/// node inside the window of E's close through the same graceful path a SIGTERM takes, which puts
/// all four there on every run. They restart without the hook. Each must log the rebuild of record
/// E, which proves it stopped inside the window, then clear epoch E's tables and start epoch E + 1
/// with an empty DAG, and no proposer may see a parent from another epoch. The cohort must then
/// reach epoch E + 2, serve verified records for epochs 0 to E + 1, agree on every block and commit
/// time, return to active consensus without clamping an EVM timestamp, and execute a transfer.
///
/// Four validators run [`BOUNDARY_WINDOW_EPOCH_SECS`] s epochs at the delayed restart tests' gc
/// depth, each serving `--metrics`. Nothing here depends on a fork: the test decodes nothing
/// in-process and makes no claim about block timestamps, so it runs under the fork epochs the lane
/// exports.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_cohort_exits_in_epoch_boundary_window() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .expect("tokio runtime");
    runtime.block_on(restarts_cohort_in_epoch_boundary_window(BEFORE_EPOCH_RECORD))
}

/// Stop the whole cohort inside epoch 0's boundary window, restart it on its own datadirs, and
/// require the network to keep closing epochs (issue #1856).
///
/// Every node of a new chain passes this window once. A node stopped in it holds no epoch record
/// at all, and its chain has entered epoch 1. Before the fix such a node refused every later
/// start ("We have epoch 0 in our database if we are past epoch 0, on 1"): startup would seed its
/// in-memory epoch-0 record only in epoch 0, and it checked that before the entry into epoch 1
/// that rebuilds a missing record. Now it seeds that record from the genesis committee, and the
/// entry rebuilds record 0 from the closing block as it rebuilds any other epoch's record.
///
/// Every validator runs with [`EXIT_BEFORE_EPOCH_RECORD_ENV`] set to 0 and stops at its close of
/// epoch 0. The checks after the restart are those of
/// [`test_restarts_cohort_exits_in_epoch_boundary_window`] with E = 0: each validator logs the
/// rebuild of record 0, and the cohort reaches epoch 2 with one certified record per epoch across
/// all four.
///
/// The epochs last [`EPOCH_ZERO_WINDOW_SECS`] s, so that all four validators serve RPC before
/// epoch 0 closes.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_cohort_exits_in_epoch_zero_boundary_window() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .expect("tokio runtime");
    runtime.block_on(restarts_cohort_in_epoch_boundary_window(BEFORE_EPOCH_ZERO_RECORD))
}

/// Stop the whole cohort after the epoch record is written and before the epoch tables are
/// cleared, restart it on its own datadirs, and require the network to keep closing epochs.
///
/// A live epoch close writes the epoch's record, exports the epoch's state, and only then clears
/// the epoch's consensus tables, so the window between the record write and the clear holds the
/// state export and is not small. A node restarted from it finds the record present and the
/// tables still holding the closed epoch's rows.
///
/// Before the fix the restart found the record and took the no-op path, so the tables were never
/// cleared. The new epoch's primary restored the old epoch's certificates into its DAG and started
/// the certificate store and the digest indexes from them. The proposer refuses parents from
/// another epoch, so the round no longer jumps, but nothing else kept the old rows out.
///
/// Every validator runs with [`EXIT_AFTER_EPOCH_RECORD_ENV`] set to [`BOUNDARY_WINDOW_EPOCH`]
/// (E = 6). The hook stops each node in that window of E's close through the same graceful path a
/// SIGTERM takes, which puts all four there on every run. They restart without the hook. Each must
/// find epoch E's rows in the tables and clear them without rebuilding the record, then start
/// epoch E + 1 with an empty DAG, and no proposer may see a parent from another epoch. The cohort
/// must then reach epoch E + 2, serve verified records for epochs 0 to E + 1, agree on every block
/// and commit time, return to active consensus without clamping an EVM timestamp, and execute a
/// transfer.
///
/// The cohort, its epochs and the fork setup are those of
/// [`test_restarts_cohort_exits_in_epoch_boundary_window`].
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_cohort_exits_after_epoch_record() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .expect("tokio runtime");
    runtime.block_on(restarts_cohort_in_epoch_boundary_window(AFTER_EPOCH_RECORD))
}

/// The body of [`test_restarts_cohort_exits_in_epoch_boundary_window`],
/// [`test_restarts_cohort_exits_in_epoch_zero_boundary_window`] and
/// [`test_restarts_cohort_exits_after_epoch_record`], which stop the cohort inside `window`.
async fn restarts_cohort_in_epoch_boundary_window(window: BoundaryWindow) -> eyre::Result<()> {
    const REFERENCE: usize = 0;
    let e = window.epoch;
    let test = window.name;
    let temp_dir = tempfile::TempDir::with_prefix(test)?;
    let temp_path = temp_dir.path();
    config_local_testnet_with_gc_depth_and_epoch_duration(
        temp_path,
        Some("restart_test".to_string()),
        None,
        RESTART_TEST_GC_DEPTH,
        window.epoch_secs,
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let free_port =
        || get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no free local port"));
    let hook_epoch = e.to_string();

    // run 0: every validator carries the hook, so each stops itself inside E's close
    let mut guard = ProcessGuard::empty();
    let mut rpc_ports = [0u16; 4];
    let mut metrics_addrs: [String; 4] = Default::default();
    for (instance, (rpc_port, metrics)) in
        rpc_ports.iter_mut().zip(metrics_addrs.iter_mut()).enumerate()
    {
        *rpc_port = free_port()?;
        *metrics = format!("127.0.0.1:{}", free_port()?);
        guard.push(start_validator_with_env(
            instance,
            bin,
            temp_path,
            *rpc_port,
            test,
            0,
            &["--metrics", metrics.as_str()],
            &[(window.env, hook_epoch.as_str())],
        ));
    }
    let rpc_urls: [String; 4] = rpc_ports.map(|port| format!("http://127.0.0.1:{port}"));
    let providers = rpc_urls
        .iter()
        .map(|url| Ok(ProviderBuilder::new().connect_http(url.parse()?)))
        .collect::<eyre::Result<Vec<_>>>()?;
    futures::future::try_join_all(providers.iter().map(wait_for_rpc)).await?;
    let endpoints: Vec<NodeEndpoints> = rpc_urls
        .iter()
        .map(|url| NodeEndpoints {
            http_url: url.clone(),
            ws_url: String::new(),
            ipc_path: String::new(),
        })
        .collect();
    let key = get_key("test-source");
    let to_account = address_from_word("testing");

    // the nodes stop at E's close, so the wait runs from inside E to two epochs past its close
    let in_e = wait_for_epoch_at_least(&providers[REFERENCE], e).await?;
    eyre::ensure!(
        in_e.epoch_id == e,
        "validator-1 was already in epoch {} when the test looked, past the epoch {e} close the \
         hook stops every node at",
        in_e.epoch_id
    );
    let epoch_secs = u64::from(window.epoch_secs);
    let exit_window =
        Duration::from_secs(epoch_seconds_remaining(&rpc_urls[REFERENCE], &in_e)? + 2 * epoch_secs);
    let deadline = Instant::now() + exit_window;
    let mut exits: [Option<ExitStatus>; 4] = [None; 4];
    while exits.iter().any(Option::is_none) && Instant::now() < deadline {
        for (instance, exit) in exits.iter_mut().enumerate().filter(|(_, exit)| exit.is_none()) {
            if let Some(child) = guard.get_mut(instance) {
                *exit = child.try_wait()?;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // every slot leaves the guard here: an exited child is reaped and its pid may be reused, and a
    // straggler is stopped by hand
    let hook_fields = [format!("epoch={e}")];
    let mut hooked = Vec::with_capacity(exits.len());
    for (instance, exit) in exits.iter().enumerate() {
        let mut child = guard
            .take(instance)
            .ok_or_else(|| eyre::eyre!("validator-{} is not running", instance + 1))?;
        let Some(status) = exit else {
            error!(
                target: "restart-test",
                instance,
                "validator-{} did not stop itself in the epoch {e} window within {exit_window:?}; \
                 stopping it",
                instance + 1
            );
            kill_child(&mut child);
            continue;
        };
        let log = node_log_lines(test, instance, 0)?;
        eyre::ensure!(
            log.iter().any(|line| log_line_matches(line, window.hook_log, &hook_fields)),
            "validator-{} exited ({status}) without the hook's `{}` line for epoch {e}: \
             test_logs/{test}/node{instance}-run0.stderr.log carries its fatal error",
            instance + 1,
            window.hook_log
        );
        eyre::ensure!(
            status.success(),
            "validator-{} stopped at the epoch {e} hook but exited with {status}, not the graceful \
             exit a SIGTERM gives",
            instance + 1
        );
        hooked.push(instance);
    }
    // the halt the rebuild window caused needed at least two validators restarted from inside it;
    // the proof wants all four, and one straggler is the most a deterministic hook should leave
    eyre::ensure!(
        hooked.len() >= 3,
        "only validators at indices {hooked:?} stopped themselves inside the epoch {e} window \
         within {exit_window:?}"
    );
    info!(target: "restart-test", ?hooked, "validators stopped inside the epoch boundary window");

    // run 1: the cohort restarts without the hook on the datadirs it left in the window
    for (instance, (rpc_port, metrics)) in
        rpc_ports.iter().zip(metrics_addrs.iter_mut()).enumerate()
    {
        *metrics = format!("127.0.0.1:{}", free_port()?);
        guard.replace(
            instance,
            start_validator_with_args(
                instance,
                bin,
                temp_path,
                *rpc_port,
                test,
                1,
                &["--metrics", metrics.as_str()],
            ),
        );
    }
    futures::future::try_join_all(providers.iter().map(wait_for_rpc)).await?;

    let window_fields = [format!("previous_epoch={e}"), format!("current_epoch={}", e + 1)];
    let stale_fields = [format!("stale_epoch={e}"), format!("current_epoch={}", e + 1)];
    if window.rebuilds_record {
        // the proof the window was hit: record E is missing on restart and rebuilt from the
        // closing block, which the engine had already executed into epoch E + 1
        for &instance in &hooked {
            wait_for_node_log_line(
                test,
                instance,
                1,
                REDERIVE_LOG,
                &window_fields,
                Duration::from_secs(60),
            )
            .await?;
        }
    } else {
        // the proof the window was hit: record E is present on restart, but epoch E's tables
        // were never cleared
        for &instance in &hooked {
            wait_for_node_log_line(
                test,
                instance,
                1,
                STALE_TABLES_CLEAR_LOG,
                &stale_fields,
                Duration::from_secs(60),
            )
            .await?;
        }
        // the record was written before the node stopped, so nothing is rebuilt
        for &instance in &hooked {
            let log = node_log_lines(test, instance, 1)?;
            if let Some(line) = log.iter().find(|line| line.contains(REDERIVE_LOG)) {
                return Err(eyre::eyre!(
                    "validator-{} rebuilt a record it wrote before it stopped: {line}",
                    instance + 1
                ));
            }
        }
    }

    // before the fixes the cohort never got past here from the rebuild window (every epoch E + 1
    // header was refused); from the after-record window the restarted primaries start from epoch
    // E's certificates instead, which the DAG check below catches
    match tokio::time::timeout(
        Duration::from_secs(window.recovery_secs),
        wait_for_epoch_at_least(&providers[REFERENCE], e + 2),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => {
            return Err(err.wrap_err(format!(
                "the cohort restarted from the epoch {e} window did not reach epoch {}: {}",
                e + 2,
                restart_halt_evidence(test, 1)
            )))
        }
        Err(_) => {
            return Err(eyre::eyre!(
                "the cohort restarted from the epoch {e} window did not reach epoch {} within \
                 {} s: {}",
                e + 2,
                window.recovery_secs,
                restart_halt_evidence(test, 1)
            ))
        }
    }

    // the rebuild or the stale-tables clear emptied epoch E's tables, so the epoch E + 1 primary
    // started from an empty DAG
    for &instance in &hooked {
        let log = node_log_lines(test, instance, 1)?;
        let after = if window.rebuilds_record {
            let rederive = log
                .iter()
                .position(|line| log_line_matches(line, REDERIVE_LOG, &window_fields))
                .ok_or_else(|| {
                    eyre::eyre!("node{instance}-run1.log lost its `{REDERIVE_LOG}` line")
                })?;
            let after = &log[rederive..];
            eyre::ensure!(
                after.iter().any(|line| log_line_matches(line, RECORD_CLEAR_LOG, &window_fields)),
                "validator-{} rebuilt the epoch {e} record without `{RECORD_CLEAR_LOG}`",
                instance + 1
            );
            after
        } else {
            let clear = log
                .iter()
                .position(|line| log_line_matches(line, STALE_TABLES_CLEAR_LOG, &stale_fields))
                .ok_or_else(|| {
                    eyre::eyre!("node{instance}-run1.log lost its `{STALE_TABLES_CLEAR_LOG}` line")
                })?;
            &log[clear..]
        };
        let dag = after
            .iter()
            .find(|line| line.contains(DAG_RESTORED_LOG))
            .ok_or_else(|| eyre::eyre!("validator-{} logged no DAG restore", instance + 1))?;
        eyre::ensure!(
            dag.contains(&format!("{DAG_RESTORED_LOG} 0 certs")),
            "validator-{}'s epoch {} primary restored epoch {e}'s certificates into its DAG: {dag}",
            instance + 1,
            e + 1
        );
    }
    for instance in 0..rpc_urls.len() {
        let log = node_log_lines(test, instance, 1)?;
        if let Some(line) = log.iter().find(|line| line.contains(FOREIGN_PARENTS_LOG)) {
            return Err(eyre::eyre!(
                "validator-{}'s proposer was handed parents from another epoch: {line}",
                instance + 1
            ));
        }
    }

    for url in &rpc_urls {
        wait_for_node_mode(url, NodeMode::CvvActive)?;
    }
    assert_epoch_records_verify(&endpoints, 0..=e + 1, BOUNDARY_WINDOW_RECORD_SECS).await?;
    // a rebuilt record is the one the network certified: every node serves one record per epoch.
    // The check above already waited for each of these records on each node, so every fetch here
    // returns at once.
    for epoch in 0..=e + 1 {
        let mut digests = BTreeSet::new();
        for url in &rpc_urls {
            digests.insert(
                fetch_verified_epoch_record(url, epoch, BOUNDARY_WINDOW_RECORD_SECS)
                    .await?
                    .digest(),
            );
        }
        eyre::ensure!(
            digests.len() == 1,
            "the four validators serve {} different records of epoch {epoch}: {digests:?}",
            digests.len()
        );
    }
    test_blocks_same(&rpc_urls)?;
    let mut walks = Vec::with_capacity(rpc_urls.len());
    for (provider, url) in providers.iter().zip(&rpc_urls) {
        let head = get_block_number(url)?;
        walks.push(walk_block_commit_times(provider, url, 0..=head).await?);
    }
    assert_nodes_agree_on_commit_times(&walks, &rpc_urls)?;
    assert_no_evm_timestamp_clamps(&metrics_addrs, &rpc_urls, test)?;
    send_and_confirm(&rpc_urls[REFERENCE], &rpc_urls[3], &key, to_account, 0)?;
    info!(
        target: "restart-test",
        ?hooked,
        "cohort restarted from the epoch boundary window kept closing epochs"
    );

    guard.kill_all();
    Ok(())
}

/// A store that fails mid-epoch stops the node at once, through `run_epoch`'s store-failure arm,
/// not at the epoch's end.
///
/// One validator runs with [`FAIL_STORE_AT_EPOCH_ENV`] set to [`STORE_FAILURE_EPOCH`] (E = 3): once
/// epoch E's tasks are running, the hook latches a durability failure in its peer-record store, as
/// a failed sync does. No epoch task writes that store every round, and a failed peer-record write
/// is only logged, so the only thing that can stop the node before E's boundary is the select arm
/// that waits on `store_failure`. Without it the node runs on to the boundary, closes E, and stops
/// only in the end-of-epoch check (`ensure_stores_durable`).
///
/// The validator must exit with code 1 (an error from `main`, not a signal), and its log must
/// carry the hook's line for E followed by the store-failure error naming the kad environment,
/// with no epoch boundary closed after the hook and no end-of-epoch durability error. The other
/// three are a quorum and must close epoch E without it.
///
/// Four validators run [`STORE_FAILURE_EPOCH_SECS`] s epochs at the delayed restart tests' gc
/// depth. Nothing here depends on a fork.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_store_failure_stops_the_node_mid_epoch() -> eyre::Result<()> {
    const E: Epoch = STORE_FAILURE_EPOCH;
    const REFERENCE: usize = 0;
    const FAILED: usize = 3;
    let _permit = super::common::acquire_test_permit();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .expect("tokio runtime");
    // short on purpose: node IPC socket paths are built under the temp dir
    let test = "storefail";
    let temp_dir = tempfile::TempDir::with_prefix(test)?;
    let temp_path = temp_dir.path();
    config_local_testnet_with_gc_depth_and_epoch_duration(
        temp_path,
        Some("restart_test".to_string()),
        None,
        RESTART_TEST_GC_DEPTH,
        STORE_FAILURE_EPOCH_SECS,
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let hook_epoch = E.to_string();

    let mut guard = ProcessGuard::empty();
    let mut rpc_ports = [0u16; 4];
    for (instance, rpc_port) in rpc_ports.iter_mut().enumerate() {
        *rpc_port =
            get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no free local port"))?;
        let env: &[(&str, &str)] = if instance == FAILED {
            &[(FAIL_STORE_AT_EPOCH_ENV, hook_epoch.as_str())]
        } else {
            &[]
        };
        guard.push(start_validator_with_env(
            instance,
            bin,
            temp_path,
            *rpc_port,
            test,
            0,
            &[],
            env,
        ));
    }
    let reference = ProviderBuilder::new()
        .connect_http(format!("http://127.0.0.1:{}", rpc_ports[REFERENCE]).parse()?);
    runtime.block_on(wait_for_rpc(&reference))?;

    // the hook fires as E's tasks start; a node that reaches E's boundary would exit there at the
    // latest, through the end-of-epoch check
    let exit_window =
        Duration::from_secs(u64::from(E + 2) * u64::from(STORE_FAILURE_EPOCH_SECS) + 60);
    let (_, status) = guard
        .wait_for_natural_exits([FAILED], exit_window)?
        .pop()
        .ok_or_else(|| eyre::eyre!("no exit status for validator-{}", FAILED + 1))?;

    let log = node_log_lines(test, FAILED, 0)?;
    let stderr = plain_log_lines(&node_log_path(test, FAILED, 0, true))?;
    let hook_fields = [format!("epoch={E}")];
    let hooked =
        log.iter().position(|line| log_line_matches(line, FAIL_STORE_HOOK_LOG, &hook_fields));
    let Some(hooked) = hooked else {
        return Err(eyre::eyre!(
            "validator-{} exited ({status}) without the hook's `{FAIL_STORE_HOOK_LOG}` line for \
             epoch {E}: test_logs/{test}/node{FAILED}-run0.stderr.log carries its fatal error",
            FAILED + 1
        ));
    };
    let after = &log[hooked..];
    if let Some(line) = after.iter().find(|line| line.contains(BOUNDARY_SUCCESS_LOG)) {
        return Err(eyre::eyre!(
            "validator-{} closed epoch {E} after its store failed, so nothing stopped it \
             mid-epoch: {line}",
            FAILED + 1
        ));
    }
    if let Some(line) = log.iter().chain(&stderr).find(|line| line.contains(ENSURE_DURABLE_LOG)) {
        return Err(eyre::eyre!(
            "validator-{} was stopped by the end-of-epoch durability check, not the store-failure \
             arm: {line}",
            FAILED + 1
        ));
    }
    let failed =
        after.iter().position(|line| line.contains(STORE_FAILED_LOG)).ok_or_else(|| {
            eyre::eyre!(
                "validator-{} logged no `{STORE_FAILED_LOG}` error after the hook's line (exit \
             {status}; see test_logs/{test}/node{FAILED}-run0.stderr.log)",
                FAILED + 1
            )
        })?;
    eyre::ensure!(
        after[failed..].iter().any(|line| line.contains(KAD_STORE_FAILED_LOG)),
        "validator-{}'s store-failure error does not name the peer-record store \
         (`{KAD_STORE_FAILED_LOG}`)",
        FAILED + 1
    );
    eyre::ensure!(
        stderr.iter().any(|line| line.contains(STORE_FAILED_LOG)),
        "validator-{} stderr lacks the `{STORE_FAILED_LOG}` error it exited with",
        FAILED + 1
    );
    eyre::ensure!(
        status.code() == Some(1),
        "validator-{} stopped on its failed store but exited with {status}, not the error exit \
         (code 1)",
        FAILED + 1
    );

    // the store failed in one node only: the other three are a quorum and close E without it
    runtime.block_on(wait_for_epoch_at_least(&reference, E + 1))?;
    info!(target: "restart-test", "a failed store stopped its node mid-epoch; the rest closed it");

    guard.kill_all();
    Ok(())
}

/// What each validator's run-`run` logs of `test` show of a restart that stopped making progress:
/// the first DAG restore after the record rebuild (the new epoch's primary), how many vote requests
/// peers refused with [`INVALID_EPOCH_LOG`], and the fatal error the process exited with, if any.
/// A validator that exited surfaces in the epoch wait only as a refused RPC connection.
fn restart_halt_evidence(test: &str, run: u32) -> String {
    (0..4)
        .map(|instance| {
            let fatal = plain_log_lines(&node_log_path(test, instance, run, true))
                .ok()
                .and_then(|stderr| stderr.into_iter().find(|line| line.starts_with("Error:")))
                .unwrap_or_else(|| "no fatal error on stderr".to_string());
            match node_log_lines(test, instance, run) {
                Ok(log) => {
                    let from =
                        log.iter().position(|line| line.contains(REDERIVE_LOG)).unwrap_or(0);
                    let dag = log[from..]
                        .iter()
                        .find(|line| line.contains(DAG_RESTORED_LOG))
                        .map_or("no DAG restore logged", String::as_str);
                    let refused =
                        log.iter().filter(|line| line.contains(INVALID_EPOCH_LOG)).count();
                    format!(
                        "node{instance}: [{dag}], {refused} `{INVALID_EPOCH_LOG}` refusals, [{fatal}]"
                    )
                }
                Err(e) => format!("node{instance}: {e}, [{fatal}]"),
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Require the engine behind each metrics endpoint to report no EVM timestamp clamped up to its
/// parent's since that process started. `metrics_addrs[i]` belongs to the node at `urls[i]`.
fn assert_no_evm_timestamp_clamps(
    metrics_addrs: &[String],
    urls: &[String],
    test: &str,
) -> eyre::Result<()> {
    for (addr, url) in metrics_addrs.iter().zip(urls) {
        // blocking socket I/O with sleeps between retries, so it runs off the runtime worker
        let clamped = tokio::task::block_in_place(|| {
            scrape_metric_value(addr, EVM_TIMESTAMP_CLAMPED_SERIES)
        })?;
        eyre::ensure!(
            clamped == 0.0,
            "{url} clamped {clamped} EVM timestamps up to their parent's: consensus let commit \
             time go backwards (node logs under test_logs/{test}/ carry the \
             \"evm timestamp clamped to parent\" warnings)"
        );
    }
    Ok(())
}

/// Check that all four nodes hold the same block hash at node 0's latest block number.
pub(crate) fn test_blocks_same(client_urls: &[String; 4]) -> eyre::Result<()> {
    info!(target: "restart-test", "calling get_block for {:?}", &client_urls[0]);
    let block0 = get_block(&client_urls[0], None)?;
    let number = u64::from_str_radix(&block0["number"].as_str().unwrap_or("0x100_000")[2..], 16)?;
    info!(target: "restart-test", ?number, "success - now calling get_block for {:?}", &client_urls[1]);
    let block = get_block(&client_urls[1], Some(number))?;
    if block0["hash"] != block["hash"] {
        return Err(Report::msg(format!(
            "Blocks between validators not the same (node 0 and 1)! block {number}: {:?} - block: {:?}",
            block0["hash"], block["hash"]
        )));
    }
    info!(target: "restart-test", ?number, "success - now calling get_block for {:?}", &client_urls[2]);
    let block = get_block(&client_urls[2], Some(number))?;
    if block0["hash"] != block["hash"] {
        return Err(Report::msg(format!(
            "Blocks between validators not the same (node 0 and 2)! block {number}: {:?} - block: {:?}",
            block0["hash"], block["hash"]
        )));
    }
    info!(target: "restart-test", ?number, "success - now calling get_block for {:?}", &client_urls[3]);
    let block = get_block(&client_urls[3], Some(number))?;
    if block0["hash"] != block["hash"] {
        return Err(Report::msg(format!(
            "Blocks between validators not the same (node 0 and 3)! block {number}: {:?} - block: {:?}",
            block0["hash"], block["hash"]
        )));
    }
    info!(target: "restart-test", "all rpcs returned same block hash");
    Ok(())
}

/// Read the versioned network readiness snapshot with bounded connection and response waits.
fn network_health_snapshot(addr: std::net::SocketAddr) -> eyre::Result<(u16, serde_json::Value)> {
    use std::io::{Read as _, Write as _};

    let mut stream = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(1))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(1)))?;
    stream.write_all(
        b"GET /health/network HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .ok_or_else(|| eyre::eyre!("network health response has no body separator"))?;
    let status = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or_else(|| eyre::eyre!("network health response has no status code"))?
        .parse::<u16>()?;
    serde_json::from_str(body).map(|snapshot| (status, snapshot)).map_err(Into::into)
}

/// A validator starting alone at genesis must serve RPC while reporting not-ready and join
/// consensus when the rest of its committee starts. The name includes `test_epoch` for the Durable
/// MDBX lane.
#[test]
#[ignore = "run with make test-epochs"]
fn test_epoch_cold_genesis_without_peers() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let temp = tempfile::TempDir::new()?;
    let log_dir = Path::new(&std::env::var("CARGO_MANIFEST_DIR")?).join("test_logs/cold_genesis");
    let startup_sync_wait = Duration::from_secs(30);
    config_local_testnet(temp.path(), Some("restart_test".to_string()), None)?;
    let health_port = get_available_tcp_port("127.0.0.1")
        .ok_or_else(|| eyre::eyre!("no health port available for cold-genesis validator"))?;
    let health_addr = std::net::SocketAddr::from(([127, 0, 0, 1], health_port));
    let health_port_arg = health_port.to_string();
    let bin = e2e_tests::get_telcoin_network_binary();
    let rpc_ports = [
        get_available_tcp_port("127.0.0.1")
            .ok_or_else(|| eyre::eyre!("no RPC port available for cold-genesis validator 0"))?,
        get_available_tcp_port("127.0.0.1")
            .ok_or_else(|| eyre::eyre!("no RPC port available for cold-genesis validator 1"))?,
        get_available_tcp_port("127.0.0.1")
            .ok_or_else(|| eyre::eyre!("no RPC port available for cold-genesis validator 2"))?,
        get_available_tcp_port("127.0.0.1")
            .ok_or_else(|| eyre::eyre!("no RPC port available for cold-genesis validator 3"))?,
    ];
    let client_urls = rpc_ports.map(|port| format!("http://127.0.0.1:{port}"));
    let [alone_port, ..] = rpc_ports;
    let [alone_url, peer_url, ..] = &client_urls;
    let mut guard = ProcessGuard::empty();
    guard.push(start_validator_with_args(
        0,
        bin,
        temp.path(),
        alone_port,
        "cold_genesis",
        0,
        &["--healthcheck", &health_port_arg],
    ));

    {
        let child = RefCell::new(
            guard.get_mut(0).ok_or_else(|| eyre::eyre!("missing cold-genesis validator"))?,
        );
        let check_alive = || {
            child.try_borrow_mut()?.try_wait()?.map_or(Ok(()), |status| {
                eyre::bail!("cold-genesis validator exited: {status} ({})", log_dir.display())
            })
        };
        // Startup sync runs before the worker creates its RPC server. Peerless networks
        // report not-ready through the monitor without adding another startup wait.
        wait_until_blocking(
            startup_sync_wait + Duration::from_secs(45),
            &format!("cold-genesis RPC ready without peers ({})", log_dir.display()),
            || {
                check_alive()?;
                Ok(call_rpc::<String, _, _>(
                    alone_url,
                    "eth_blockNumber",
                    rpc_params![],
                    0,
                    "cold-genesis readiness",
                )
                .is_ok())
            },
        )?;

        // Keep observing disconnected primary and worker swarms across a monitor retry
        // while RPC and the original process remain alive, then introduce the peers.
        let observation = Duration::from_secs(5);
        let started = Instant::now();
        wait_until_blocking(
            observation + Duration::from_secs(30),
            &format!("cold-genesis RPC stays available without peers ({})", log_dir.display()),
            || {
                check_alive()?;
                let (status, snapshot) = network_health_snapshot(health_addr)?;
                let disconnected = status == 503
                    && snapshot.get("version").and_then(serde_json::Value::as_u64) == Some(1)
                    && snapshot.get("status").and_then(serde_json::Value::as_str)
                        == Some("not_ready")
                    && snapshot
                        .get("primary")
                        .and_then(|primary| primary.get("status"))
                        .and_then(serde_json::Value::as_str)
                        == Some("disconnected")
                    && snapshot.get("workers").and_then(serde_json::Value::as_array).is_some_and(
                        |workers| {
                            !workers.is_empty()
                                && workers.iter().all(|worker| {
                                    worker
                                        .get("connectivity")
                                        .and_then(|connectivity| connectivity.get("status"))
                                        .and_then(serde_json::Value::as_str)
                                        == Some("disconnected")
                                })
                        },
                    );
                call_rpc::<String, _, _>(
                    alone_url,
                    "eth_blockNumber",
                    rpc_params![],
                    0,
                    "cold-genesis liveness",
                )
                .wrap_err("cold-genesis RPC stopped responding while alone")?;
                Ok(disconnected && started.elapsed() >= observation)
            },
        )?;
    }

    rpc_ports.into_iter().enumerate().skip(1).for_each(|(instance, port)| {
        guard.push(start_validator(instance, bin, temp.path(), port, "cold_genesis", 0));
    });
    network_advancing(&client_urls)?;
    wait_for_node_mode(alone_url, NodeMode::CvvActive)?;
    wait_until_blocking(Duration::from_secs(30), "cold-genesis network becomes reachable", || {
        network_health_snapshot(health_addr).map(|(status, snapshot)| {
            status == 200
                && snapshot.get("status").and_then(serde_json::Value::as_str) == Some("reachable")
        })
    })?;

    // Active mode is optimistic. Require a transaction submitted by the original process to be
    // confirmed by a peer, then applied locally, to prove that consensus actually formed.
    let key = get_key("test-source");
    send_and_confirm(alone_url, peer_url, &key, address_from_word("cold-genesis-target"), 0)?;
    wait_for_block(alone_url, get_block_number(peer_url)?)?;
    guard.finish();
    Ok(())
}

/// Test that an observer started AFTER validators have already produced blocks
/// can catch up to the current chain height.
/// This tests the state-sync catch-up path which is critical for observer reliability.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_observer_late_join_catchup() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    info!(target: "restart-test", "test_observer_late_join_catchup");
    let tmp_guard = tempfile::TempDir::new().expect("tempdir is okay");
    let temp_path = tmp_guard.path().to_path_buf();
    {
        config_local_testnet(&temp_path, Some("restart_test".to_string()), None)
            .expect("failed to config");
    }
    let bin = e2e_tests::get_telcoin_network_binary();

    // Start 4 validators WITHOUT the observer
    let mut guard = ProcessGuard::empty();
    let mut client_urls = [
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
    ];
    for (i, url) in client_urls.iter_mut().enumerate() {
        let rpc_port = get_available_tcp_port("127.0.0.1")
            .expect("Failed to get an ephemeral rpc port for child!");
        url.push_str(&format!(":{rpc_port}"));
        guard.push(start_validator(i, bin, &temp_path, rpc_port, "late_join", 0));
    }

    // Wait for validators to produce blocks
    network_advancing(&client_urls)?;

    // Send transactions to advance chain further
    let key = get_key("test-source");
    let to_account = address_from_word("late-join-target");
    send_and_confirm(&client_urls[0], &client_urls[1], &key, to_account, 0)?;

    // node1 confirmed the first transfer (EL block 1). The next call reads its baseline
    // balance from node2, so wait for node2 to catch up to that block first — otherwise a
    // stale baseline of 0 makes `expected` 10 TEL too low while the confirm poll observes
    // the full 20 TEL, failing the assertion. Mirrors the barrier in run_observer_tests.
    let target_block = get_block_number(&client_urls[1])?;
    wait_for_block(&client_urls[2], target_block)?;

    send_and_confirm(&client_urls[1], &client_urls[2], &key, to_account, 1)?;

    // Record current validator consensus height
    let validator_consensus_height = get_latest_consensus_header_number(&client_urls[0])?;
    info!(target: "restart-test", ?validator_consensus_height, "validators advanced, now starting observer");

    // NOW start the observer (it must catch up from behind)
    let obs_rpc_port = get_available_tcp_port("127.0.0.1")
        .expect("Failed to get an ephemeral rpc port for observer!");
    let obs_url = format!("http://127.0.0.1:{obs_rpc_port}");
    guard.push(start_observer(4, bin, &temp_path, obs_rpc_port, "late_join", 0));

    // Observer must catch up to at least the validator consensus height we recorded.
    // Guard cleanup handles all process shutdown on drop; on timeout the `?` surfaces the
    // same effective failure ("observer did not catch up") the old assert produced.
    wait_until_blocking(
        Duration::from_secs(120),
        "observer caught up to validator (test_logs/late_join/)",
        || {
            Ok(get_latest_consensus_header_number(&obs_url)
                .map(|h| h >= validator_consensus_height)
                .unwrap_or(false))
        },
    )?;
    guard.finish();
    Ok(())
}

/// Test that an observer can recover after being paused (simulating network partition).
/// Uses SIGSTOP/SIGCONT to pause the observer while validators continue producing blocks,
/// then verifies the observer catches back up.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_observer_reconnect_after_pause() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    info!(target: "restart-test", "test_observer_reconnect_after_pause");
    let tmp_guard = tempfile::TempDir::new().expect("tempdir is okay");
    let temp_path = tmp_guard.path().to_path_buf();
    {
        config_local_testnet(&temp_path, Some("restart_test".to_string()), None)
            .expect("failed to config");
    }
    let bin = e2e_tests::get_telcoin_network_binary();

    // Start 4 validators + 1 observer
    let mut guard = ProcessGuard::empty();
    let mut client_urls = [
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
        "http://127.0.0.1".to_string(),
    ];
    for (i, url) in client_urls.iter_mut().enumerate() {
        let rpc_port = get_available_tcp_port("127.0.0.1")
            .expect("Failed to get an ephemeral rpc port for child!");
        url.push_str(&format!(":{rpc_port}"));
        guard.push(start_validator(i, bin, &temp_path, rpc_port, "reconnect", 0));
    }
    let obs_rpc_port = get_available_tcp_port("127.0.0.1")
        .expect("Failed to get an ephemeral rpc port for observer!");
    let obs_url = format!("http://127.0.0.1:{obs_rpc_port}");
    guard.push(start_observer(4, bin, &temp_path, obs_rpc_port, "reconnect", 0));

    // Wait for the network to advance, then for the observer to reach the consensus height that
    // validator 0 reported earlier in the same poll. The start value below is then in sync.
    network_advancing(&client_urls)?;
    wait_until_blocking(
        Duration::from_secs(45),
        "observer in sync with validator 0 before pause (test_logs/reconnect/)",
        || {
            Ok(get_latest_consensus_header_number(&client_urls[0])
                .and_then(|validator| {
                    get_latest_consensus_header_number(&obs_url)
                        .map(|observer| observer > 0 && observer >= validator)
                })
                .unwrap_or(false))
        },
    )?;

    let initial_obs_consensus_height = get_latest_consensus_header_number(&obs_url)?;
    info!(target: "restart-test", ?initial_obs_consensus_height, "observer synced, pausing it");

    // SIGSTOP the observer (simulate network partition / process freeze)
    let obs_pid = Pid::from_raw(guard.get_mut(4).expect("observer child").id() as i32);
    signal::kill(obs_pid, Signal::SIGSTOP)?;

    // Let validators advance for 15 seconds while observer is paused
    std::thread::sleep(Duration::from_secs(15));
    let validator_consensus_height_during_pause =
        get_latest_consensus_header_number(&client_urls[0])?;
    info!(target: "restart-test", ?validator_consensus_height_during_pause, "validators advanced while observer paused");
    assert!(
        validator_consensus_height_during_pause > initial_obs_consensus_height + 5,
        "Validators should have advanced significantly"
    );

    // SIGCONT the observer (resume)
    signal::kill(obs_pid, Signal::SIGCONT)?;
    info!(target: "restart-test", "observer resumed, waiting for catchup");

    // Observer must catch up. Guard cleanup handles all process shutdown on drop; on timeout
    // the `?` surfaces the same effective failure ("observer did not recover") the old assert
    // produced.
    wait_until_blocking(
        Duration::from_secs(60),
        "observer recovered after SIGCONT (test_logs/reconnect/)",
        || {
            Ok(get_latest_consensus_header_number(&obs_url)
                .map(|h| h >= validator_consensus_height_during_pause)
                .unwrap_or(false))
        },
    )?;
    guard.finish();
    Ok(())
}

/// Word for the funded genesis account that drives load in [`test_restarts_lagged_under_load`].
///
/// It is separate from `test-source`, so the load never races the nonces of other transfers.
const LOAD_SOURCE: &str = "load-source";

/// Time limit for a lagged validator to catch up and rejoin while the load runs.
///
/// Longer than the unloaded catch-up wait, because the restarted node executes a non-empty block
/// for every output it syncs.
const LOADED_REJOIN_TIMEOUT: Duration = Duration::from_secs(120);

/// Pending nonce of `address` on `node`, from `eth_getTransactionCount`.
fn pending_nonce(node: &str, address: Address) -> eyre::Result<u128> {
    let count: String = call_rpc(
        node,
        "eth_getTransactionCount",
        rpc_params![address, "pending"],
        1,
        "eth_getTransactionCount",
    )?;
    u128::from_str_radix(count.trim_start_matches("0x"), 16)
        .wrap_err("eth_getTransactionCount returned a count that is not hex")
}

/// Send value transfers from [`LOAD_SOURCE`] through `node` until `stop` is set.
///
/// `sent` counts the accepted transfers. A failed send resyncs the nonce from the pool, so a full
/// per-sender pool slows the load to the rate of block inclusion instead of ending it.
fn spawn_load(
    node: String,
    stop: Arc<AtomicBool>,
    sent: Arc<AtomicU64>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let key = get_key(LOAD_SOURCE);
        let source = address_from_word(LOAD_SOURCE);
        let sink = address_from_word("load-sink");
        std::iter::successors(Some(0u128), |&nonce| {
            (!stop.load(Ordering::Relaxed)).then(|| {
                send_tel(&node, &key, sink, 1, TEST_GAS_PRICE, 21000, nonce).map_or_else(
                    |_| {
                        std::thread::sleep(Duration::from_millis(100));
                        pending_nonce(&node, source).unwrap_or(nonce)
                    },
                    |_| {
                        sent.fetch_add(1, Ordering::Relaxed);
                        nonce + 1
                    },
                )
            })
        })
        .for_each(|_nonce| {});
    })
}

/// A validator restarted far behind while transactions keep flowing must catch up and rejoin
/// consensus before the load stops (issue #1513), once and for good (issue #1518).
///
/// Before the fix a catching-up node rejoined only when the output it had just handled was the
/// newest known header. A node that must execute every output does not reach that point while the
/// committee keeps committing, so it stayed inactive until the load dropped.
///
/// After the rejoin the node must hold it under the same load ([`check_rejoin_held`]): one rejoin,
/// still `CvvActive` past the rejoin grace, no demotion after the promotion, its own headers
/// certified, no certificate fetch failing on missing parents and no stale header re-proposed. On
/// the bench a promoted node whose peers had pruned the rounds it rebuilt from kept failing those
/// fetches, never committed and was demoted again 41 rounds later; at this test's `gc_depth` the
/// peers keep more rounds than the node needs, so that failure needs a deeper `gc_depth` to show.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_lagged_under_load() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let test = "restarts_lagged_under_load";
    let tmp_guard = tempfile::TempDir::new()?;
    let temp_path = tmp_guard.path().to_path_buf();
    let funded = vec![(
        address_from_word(LOAD_SOURCE),
        GenesisAccount::default().with_balance(U256::from(parse_ether("10_000_000")?)),
    )];
    config_local_testnet_with_gc_depth(
        &temp_path,
        Some("restart_test".to_string()),
        Some(funded),
        Some(RESTART_TEST_GC_DEPTH),
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let rpc_ports = (0..4)
        .map(|_| {
            get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no rpc port available"))
        })
        .collect::<eyre::Result<Vec<u16>>>()?;
    let rpc_port2 =
        rpc_ports.get(2).copied().ok_or_else(|| eyre::eyre!("missing rpc port for node 2"))?;
    let client_urls = <[String; 4]>::try_from(
        rpc_ports.iter().map(|port| format!("http://127.0.0.1:{port}")).collect::<Vec<_>>(),
    )
    .map_err(|_| eyre::eyre!("expected four rpc urls"))?;
    let mut guard = ProcessGuard::empty();
    rpc_ports.iter().enumerate().for_each(|(i, &rpc_port)| {
        guard.push(start_validator(i, bin, &temp_path, rpc_port, test, 0));
    });

    let stop = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let load = spawn_load(client_urls[0].clone(), Arc::clone(&stop), Arc::clone(&sent));

    let mut rejoin = || -> eyre::Result<String> {
        network_advancing(&client_urls)?;
        wait_until_blocking(Duration::from_secs(30), "load transfers accepted", || {
            Ok(sent.load(Ordering::Relaxed) > 0)
        })?;
        let mut child2 = guard.take(2).ok_or_else(|| eyre::eyre!("missing child 2"))?;
        kill_child(&mut child2);
        wait_for_downtime(&client_urls, RESTART_TEST_DOWNTIME_SECS)?;
        let metrics_port = get_available_tcp_port("127.0.0.1")
            .ok_or_else(|| eyre::eyre!("no metrics port available for restarted validator"))?;
        let metrics_addr = format!("127.0.0.1:{metrics_port}");
        let sent_at_restart = sent.load(Ordering::Relaxed);
        guard.replace(
            2,
            start_validator_with_args(
                2,
                bin,
                &temp_path,
                rpc_port2,
                test,
                1,
                &["--metrics", &metrics_addr],
            ),
        );
        wait_until_blocking(
            LOADED_REJOIN_TIMEOUT,
            "lagged validator to catch up and rejoin while the load runs",
            || {
                Ok(scrape_metrics(&metrics_addr).is_ok_and(|metrics| {
                    get_node_mode(&client_urls[2])
                        .is_ok_and(|mode| restart_catch_up_complete(mode, &metrics))
                }))
            },
        )?;
        eyre::ensure!(
            !load.is_finished() && sent.load(Ordering::Relaxed) > sent_at_restart,
            "the load stopped before the lagged validator rejoined"
        );
        check_rejoin_held(&client_urls[2], &metrics_addr, test, 1)
    };
    let rejoined = rejoin();
    stop.store(true, Ordering::Relaxed);
    let joined = load.join().map_err(|_| eyre::eyre!("load thread panicked"));
    guard.kill_all();
    let evidence = rejoined
        .wrap_err(format!("lagged rejoin under load failed, check logs in test_logs/{test}/"))?;
    eprintln!("{test}: {evidence}");
    joined
}

/// How long [`check_rejoin_held`] waits after the rejoin before it checks that the rejoin held:
/// past the rejoin grace (`REJOIN_DEMOTION_GRACE`), inside which a promoted node is not demoted
/// for trailing the activity window.
const REJOIN_HOLD: Duration =
    tn_types::REJOIN_DEMOTION_GRACE.saturating_add(Duration::from_secs(5));

/// The line the executor's subscriber logs when it promotes a catching-up node.
const REJOIN_LOG: &str = "attempting to rejoin consensus";

/// The line a vote aggregator logs when one of this node's own headers gathers a quorum of votes.
const OWN_CERTIFICATE_LOG: &str = "quorum reached";

/// The line the certificate fetcher logs when a fetched certificate cannot be accepted.
const FETCH_FAILED_LOG: &str = "Fetch task failed";

/// The line the proposer logs when it sends a stored header again.
const REPROPOSE_LOG: &str = "reproposing header";

/// The line state sync logs when it seeds the consensus rounds of a promoted node.
const PRIMED_LOG: &str = "primed consensus rounds";

/// Check that the lagged validator at `node` (metrics at `metrics_addr`, run `run` of `test`'s
/// node 2) holds its rejoin, [`REJOIN_HOLD`] after it is first seen back in `CvvActive`.
///
/// The node must still be `CvvActive`, its process must have counted exactly one rejoin
/// (`tn_node_mode_transitions_total{to="cvv_active",reason="rejoin"}`) and no demotion since the
/// rejoin was seen. The demotion that sent the restarted node to catch-up is counted before the
/// rejoin and is expected. After the last [`REJOIN_LOG`] line its log must show at least one own
/// header certified ([`OWN_CERTIFICATE_LOG`]), no [`FETCH_FAILED_LOG`] for missing parents and no
/// [`REPROPOSE_LOG`] of a header more than [`RESTART_TEST_GC_DEPTH`] rounds below the newest
/// consensus header. The size of the restored DAG, the rejoin-grace holds and the seeded rounds are
/// recorded without an expectation: the DAG of a promoted node refills from its peers.
fn check_rejoin_held(node: &str, metrics_addr: &str, test: &str, run: u32) -> eyre::Result<String> {
    let at_rejoin = scrape_metrics(metrics_addr)?;
    let demotions_at_rejoin =
        labeled_sample(&at_rejoin, MODE_TRANSITIONS, &[TO_INACTIVE])?.unwrap_or(0.0);
    std::thread::sleep(REJOIN_HOLD);

    let mode = get_node_mode(node)?;
    let body = scrape_metrics(metrics_addr)?;
    let rejoins =
        labeled_sample(&body, MODE_TRANSITIONS, &[r#"to="cvv_active""#, r#"reason="rejoin""#])?
            .unwrap_or(0.0);
    let demotions = labeled_sample(&body, MODE_TRANSITIONS, &[TO_INACTIVE])?.unwrap_or(0.0);
    let transitions = samples_of(&body, MODE_TRANSITIONS);
    eyre::ensure!(
        mode == NodeMode::CvvActive && rejoins == 1.0 && demotions == demotions_at_rejoin,
        "the rejoin did not hold {REJOIN_HOLD:?} later: mode {mode:?}, {rejoins} rejoins, \
         demotions {demotions_at_rejoin} at the rejoin and {demotions} now ({transitions})"
    );
    let grace_holds =
        labeled_sample(&body, "tn_primary_rejoin_grace_holds_total", &[])?.unwrap_or(0.0);

    let lines = node_log_lines(test, 2, run)?;
    let promoted = lines
        .iter()
        .rposition(|line| line.contains(REJOIN_LOG))
        .ok_or_else(|| eyre::eyre!("node 2 run {run} never logged `{REJOIN_LOG}`"))?;
    let after = &lines[promoted + 1..];
    let restored_certs = after.iter().find_map(|line| {
        line.split(DAG_RESTORED_LOG).nth(1)?.split_whitespace().next()?.parse::<u64>().ok()
    });
    let restored_certs =
        restored_certs.ok_or_else(|| eyre::eyre!("no `{DAG_RESTORED_LOG}` after the promotion"))?;
    let own_certificates = after.iter().filter(|line| line.contains(OWN_CERTIFICATE_LOG)).count();
    let fetch_failures = after
        .iter()
        .filter(|line| line.contains(FETCH_FAILED_LOG) && line.contains("missing parents"))
        .collect::<Vec<_>>();
    let stale_reproposals = after
        .iter()
        .filter(|line| line.contains(REPROPOSE_LOG))
        .filter(|line| {
            log_field(line, "header_round")
                .zip(log_field(line, "newest_round"))
                .is_some_and(|(header, newest)| header + u64::from(RESTART_TEST_GC_DEPTH) < newest)
        })
        .collect::<Vec<_>>();
    eyre::ensure!(
        own_certificates > 0 && fetch_failures.is_empty() && stale_reproposals.is_empty(),
        "after the promotion node 2 certified {own_certificates} own headers, logged {} fetch \
         failures for missing parents (first {:?}) and {} re-proposals more than \
         {RESTART_TEST_GC_DEPTH} rounds below the newest header (first {:?})",
        fetch_failures.len(),
        fetch_failures.first(),
        stale_reproposals.len(),
        stale_reproposals.first()
    );
    let primed = after
        .iter()
        .find(|line| line.contains(PRIMED_LOG))
        .map(|line| (log_field(line, "primary_round"), log_field(line, "newest_round")));
    Ok(format!(
        "one rejoin held {REJOIN_HOLD:?} ({transitions}), dag restored with {restored_certs} \
         certs, {own_certificates} own certificates after the promotion, {grace_holds} rejoin \
         grace holds, primed (primary_round, newest_round) {primed:?}"
    ))
}

/// Node whose execution [`test_slow_execution_stays_active`] slows.
const SLOW_NODE: usize = 2;

/// Environment variable of the engine's execution-delay test hook
/// (`tn_types::test_hooks::execution_delay`), set on [`SLOW_NODE`] only.
const EXECUTION_DELAY_ENV: &str = "TN_TEST_EXECUTION_DELAY_MS";

/// Milliseconds [`SLOW_NODE`] sleeps before it executes each output that carries batches.
///
/// The delay `d` keeps the slowed node's lag well below the commit run-ahead bound
/// (`tn_types::MAX_COMMIT_RUN_AHEAD_ROUNDS`, 1000 rounds), past which its commits are held and the
/// activity window demotes it by design. Under load the e2e committee advances `r` = 5.9 to 6.3
/// rounds a second with a leader every two rounds, every output carries batches, and the slowed
/// node executes one output every `d` plus about 25 ms, two rounds each. Its lag grows by
/// `r - 2/d`, about 2.3 rounds a second at `d` = 0.5 s: it passes the 15-round activity window of
/// [`RESTART_TEST_GC_DEPTH`] about 7 s into the load and reached 130 to 152 rounds by the end of
/// the 60-s [`SLOW_EXECUTION_WINDOW`] `W` in the measured runs.
///
/// The backlog at the stop, `B = (r/2 - 1/d) * W` (about 70 outputs), plus the `E` outputs that
/// still carry batches after the stop (batches the load left waiting for a header, 3 to 109
/// measured), drains in `D = (B + E) * d` while consensus keeps committing, so the lag peaks below
/// `r * D`: about 220 rounds at `E` = 0 and 560 at `E` = 109, the latter only if execution made no
/// progress during the drain. The measured peaks were 172 to 300 rounds. At the earlier 1.5 s, `B`
/// alone was about 150 outputs and `D` about 220 s, and the lag reached the bound.
const SLOW_EXECUTION_DELAY_MS: &str = "500";

/// How long [`test_slow_execution_stays_active`] watches the slowed validator under load.
const SLOW_EXECUTION_WINDOW: Duration = Duration::from_secs(60);

/// Interval between the slowed validator's mode and metrics polls.
const SLOW_EXECUTION_POLL: Duration = Duration::from_secs(2);

/// Time limit for the slowed validator's execution to return inside the activity window once the
/// load stops.
///
/// The drain `D` of [`SLOW_EXECUTION_DELAY_MS`] took 37 to 98 s in the measured runs (35 to 90 s
/// by its arithmetic). The limit leaves more than twice the slowest, for a busier host.
const SLOW_EXECUTION_CATCH_UP: Duration = Duration::from_secs(240);

/// Prometheus series of node mode changes, labelled `to` and `reason`.
const MODE_TRANSITIONS: &str = "tn_node_mode_transitions_total";

/// The `to` label of a demotion in [`MODE_TRANSITIONS`].
const TO_INACTIVE: &str = r#"to="cvv_inactive""#;

/// Prometheus gauge of how many rounds a node's committed round leads its executed round.
const EXEC_LAG_ROUNDS: &str = "tn_primary_consensus_exec_lag_rounds";

/// Prometheus gauge of a node's committed round.
const COMMITTED_ROUND: &str = "tn_primary_committed_round";

/// Prometheus counter of the commits a node held because its execution fell more than
/// `tn_types::MAX_COMMIT_RUN_AHEAD_ROUNDS` behind them.
const RUN_AHEAD_BLOCKED: &str = "tn_primary_commit_run_ahead_blocked_total";

/// The warning a node logs when it demotes itself for falling behind consensus.
const BEHIND_LOG: &str = "we are behind";

/// A validator whose execution trails its commits by more than the activity window stays an active
/// voter while the committee runs under load (issues #1781 and #1782).
///
/// [`SLOW_NODE`]'s engine sleeps [`SLOW_EXECUTION_DELAY_MS`] before it executes each output with
/// batches, so under load its execution falls more than `gc_activity_window(gc_depth)` (15 rounds
/// at [`RESTART_TEST_GC_DEPTH`]) behind its commits. Commits do not wait for execution, so the
/// slowed node's committed round keeps pace with the committee and the activity window, which
/// measures how far commits trail an incoming certificate, is never crossed: for
/// [`SLOW_EXECUTION_WINDOW`] the node is `CvvActive` at every poll, counts no demotion and logs no
/// [`BEHIND_LOG`], while its execution lag exceeds the window at least once and every node's
/// committed round advances by more than the window. Once the load stops, its execution returns
/// inside the window while the node stays `CvvActive` at every poll and its commit run-ahead gate
/// never holds a commit ([`RUN_AHEAD_BLOCKED`] stays 0). A held commit freezes the committed round
/// and demotes the node `outside_gc_window` by design, so the test sizes the backlog to peak well
/// below `MAX_COMMIT_RUN_AHEAD_ROUNDS` (see [`SLOW_EXECUTION_DELAY_MS`]); a zero count tells a
/// caught-up node from one the gate demoted.
///
/// This fails on the base, where Bullshark waited for local execution before each commit: the
/// slowed node's committed round froze with its execution, and the first certificate more than 15
/// rounds ahead demoted it (`we are behind`, `tn_node_mode_transitions_total{to="cvv_inactive",
/// reason="outside_gc_window"}`) within about 15 s of load. The bench-4 slow-fsync validators were
/// demoted the same way, 41 rounds behind at the devnet `gc_depth` of 50.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_slow_execution_stays_active() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let test = "slow_execution_stays_active";
    let tmp_guard = tempfile::TempDir::new()?;
    let temp_path = tmp_guard.path().to_path_buf();
    let funded = vec![(
        address_from_word(LOAD_SOURCE),
        GenesisAccount::default().with_balance(U256::from(parse_ether("10_000_000")?)),
    )];
    config_local_testnet_with_gc_depth(
        &temp_path,
        Some("restart_test".to_string()),
        Some(funded),
        Some(RESTART_TEST_GC_DEPTH),
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let port =
        || get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no port available"));
    let nodes = (0..4)
        .map(|_| Ok((port()?, format!("127.0.0.1:{}", port()?))))
        .collect::<eyre::Result<Vec<(u16, String)>>>()?;
    let client_urls = <[String; 4]>::try_from(
        nodes
            .iter()
            .map(|(rpc_port, _)| format!("http://127.0.0.1:{rpc_port}"))
            .collect::<Vec<_>>(),
    )
    .map_err(|_| eyre::eyre!("expected four rpc urls"))?;
    let metrics_addrs = nodes.iter().map(|(_, addr)| addr.as_str()).collect::<Vec<_>>();
    let mut guard = ProcessGuard::empty();
    nodes.iter().enumerate().for_each(|(i, (rpc_port, metrics_addr))| {
        let env: &[(&str, &str)] =
            if i == SLOW_NODE { &[(EXECUTION_DELAY_ENV, SLOW_EXECUTION_DELAY_MS)] } else { &[] };
        let args = ["--metrics", metrics_addr.as_str()];
        guard.push(start_validator_with_env(i, bin, &temp_path, *rpc_port, test, 0, &args, env));
    });

    let stop = Arc::new(AtomicBool::new(false));
    let sent = Arc::new(AtomicU64::new(0));
    let load = spawn_load(client_urls[0].clone(), Arc::clone(&stop), Arc::clone(&sent));
    let checked =
        check_slow_execution_stays_active(&client_urls, &metrics_addrs, test, &stop, &sent);
    stop.store(true, Ordering::Relaxed);
    let joined = load.join().map_err(|_| eyre::eyre!("load thread panicked"));
    guard.kill_all();
    let summary = checked.wrap_err(format!(
        "slowed validator did not stay active under load, check logs in test_logs/{test}/"
    ))?;
    eprintln!("{test}: {summary}");
    joined
}

/// The checks of [`test_slow_execution_stays_active`]: [`SLOW_NODE`] stays active under load for
/// [`SLOW_EXECUTION_WINDOW`] while its execution lags, then `stop` ends the load and its execution
/// catches up. Returns the observed values for the test's summary line.
fn check_slow_execution_stays_active(
    client_urls: &[String; 4],
    metrics_addrs: &[&str],
    test: &str,
    stop: &AtomicBool,
    sent: &AtomicU64,
) -> eyre::Result<String> {
    network_advancing(client_urls)?;
    wait_until_blocking(Duration::from_secs(30), "load transfers accepted", || {
        Ok(sent.load(Ordering::Relaxed) > 0)
    })?;
    let window = f64::from(tn_types::gc_activity_window(RESTART_TEST_GC_DEPTH));
    let slow_url = &client_urls[SLOW_NODE];
    let slow_metrics = metrics_addrs[SLOW_NODE];
    let committed_rounds = || {
        metrics_addrs
            .iter()
            .map(|addr| scrape_metric_value(addr, COMMITTED_ROUND))
            .collect::<eyre::Result<Vec<f64>>>()
    };
    let start_rounds = committed_rounds()?;

    let start = Instant::now();
    let mut max_lag = 0.0_f64;
    let mut polls = 0_u32;
    while start.elapsed() < SLOW_EXECUTION_WINDOW {
        std::thread::sleep(SLOW_EXECUTION_POLL);
        polls += 1;
        let at = format!("{}s into the load (poll {polls})", start.elapsed().as_secs());
        max_lag = max_lag.max(poll_slow_node(slow_url, slow_metrics, &at)?);
    }

    let end_rounds = committed_rounds()?;
    let loaded = start.elapsed();
    let advanced = start_rounds.iter().zip(&end_rounds).map(|(s, e)| e - s).collect::<Vec<_>>();
    eyre::ensure!(
        advanced.iter().all(|rounds| *rounds > window),
        "a node's committed round advanced no more than the {window}-round activity window in \
         {SLOW_EXECUTION_WINDOW:?} of load: committed rounds {start_rounds:?} -> {end_rounds:?}"
    );
    eyre::ensure!(
        max_lag > window,
        "node {SLOW_NODE}'s execution never trailed its commits by more than the {window}-round \
         activity window (max {max_lag} over {polls} polls), so the run did not test the window"
    );
    let behind = node_log_lines(test, SLOW_NODE, 0)?
        .into_iter()
        .filter(|line| line.contains(BEHIND_LOG))
        .collect::<Vec<_>>();
    eyre::ensure!(
        behind.is_empty(),
        "node {SLOW_NODE} logged {} `{BEHIND_LOG}` lines, the first: {:?}",
        behind.len(),
        behind.first()
    );

    // the backlog drains while consensus keeps committing, so the lag still grows until the last
    // output with batches executes: every poll of the drain must also find the node active and
    // its run-ahead gate idle
    stop.store(true, Ordering::Relaxed);
    let stopped = Instant::now();
    let mut peak_lag = 0.0_f64;
    loop {
        let at = format!("{}s after the load stopped", stopped.elapsed().as_secs());
        let lag = poll_slow_node(slow_url, slow_metrics, &at)?;
        peak_lag = peak_lag.max(lag);
        if lag < window {
            break;
        }
        eyre::ensure!(
            stopped.elapsed() < SLOW_EXECUTION_CATCH_UP,
            "node {SLOW_NODE}'s execution did not return inside the {window}-round activity \
             window within {SLOW_EXECUTION_CATCH_UP:?} of the load stopping: exec lag {lag} \
             rounds (peak {peak_lag})"
        );
        std::thread::sleep(SLOW_EXECUTION_POLL);
    }
    let catch_up = stopped.elapsed();
    let rate = advanced[SLOW_NODE] / loaded.as_secs_f64();
    Ok(format!(
        "{rate:.1} rounds/s under load, max exec lag {max_lag} rounds (window {window}) over \
         {polls} polls, committed rounds advanced {advanced:?}, peak exec lag {peak_lag} rounds \
         and no run-ahead hold while the backlog drained, caught up {catch_up:?} after the load \
         stopped, {} transfers sent",
        sent.load(Ordering::Relaxed)
    ))
}

/// One poll of [`SLOW_NODE`] for [`check_slow_execution_stays_active`], `at` naming when for an
/// error: its execution lag in rounds, once its mode, its mode gauge and its demotion count show
/// it `CvvActive` and [`RUN_AHEAD_BLOCKED`] shows that its commits were never held.
///
/// The counter is required to be served, so a renamed series cannot pass for zero holds.
fn poll_slow_node(url: &str, metrics_addr: &str, at: &str) -> eyre::Result<f64> {
    let mode = get_node_mode(url).wrap_err_with(|| format!("node {SLOW_NODE} mode {at}"))?;
    let body = scrape_metrics(metrics_addr)?;
    let lag = labeled_sample(&body, EXEC_LAG_ROUNDS, &[])?
        .ok_or_else(|| eyre::eyre!("node {SLOW_NODE} serves no {EXEC_LAG_ROUNDS}"))?;
    let held = labeled_sample(&body, RUN_AHEAD_BLOCKED, &[])?
        .ok_or_else(|| eyre::eyre!("node {SLOW_NODE} serves no {RUN_AHEAD_BLOCKED}"))?;
    let active = labeled_sample(&body, "tn_node_mode", &[r#"mode="cvv_active""#])?;
    let demotions = labeled_sample(&body, MODE_TRANSITIONS, &[TO_INACTIVE])?.unwrap_or(0.0);
    eyre::ensure!(
        mode == NodeMode::CvvActive && active == Some(1.0) && demotions == 0.0 && held == 0.0,
        "node {SLOW_NODE} left CvvActive or held a commit {at}: mode {mode:?}, \
         tn_node_mode{{mode=\"cvv_active\"}} {active:?}, {demotions} demotions ({}), {held} \
         commits held by the run-ahead gate, exec lag {lag} rounds",
        samples_of(&body, MODE_TRANSITIONS)
    );
    Ok(lag)
}

/// The sum of every sample of the prometheus series `name` in the scrape `body` whose label set
/// holds each of `labels` (each a `key="value"` pair), or `None` when no sample matches.
///
/// A labelled counter has no sample until it first counts, so `None` reads as "never" for
/// [`MODE_TRANSITIONS`]. Without `labels` every sample of `name` matches. A sample whose value
/// does not parse is an error, so a format change cannot pass for an absent series.
fn labeled_sample(body: &str, name: &str, labels: &[&str]) -> eyre::Result<Option<f64>> {
    let mut total = None;
    for line in body.lines().map(str::trim).filter(|line| !line.starts_with('#')) {
        let Some(rest) = line.strip_prefix(name) else { continue };
        let (set, value) = match rest.strip_prefix('{') {
            Some(labelled) => match labelled.rsplit_once('}') {
                Some(split) => split,
                None => continue,
            },
            None if rest.starts_with(char::is_whitespace) => ("", rest),
            // a longer series name that merely starts with `name`
            None => continue,
        };
        if !labels.iter().all(|label| set.split(',').any(|pair| pair == *label)) {
            continue;
        }
        let raw = value.split_whitespace().next().unwrap_or_default();
        let value: f64 =
            raw.parse().map_err(|e| eyre::eyre!("sample of `{name}` has value {raw:?}: {e}"))?;
        total = Some(total.unwrap_or(0.0) + value);
    }
    Ok(total)
}

/// Every sample line of the prometheus series `name` in the scrape `body`, joined for an error
/// message.
fn samples_of(body: &str, name: &str) -> String {
    body.lines()
        .map(str::trim)
        .filter(|line| {
            line.starts_with(&format!("{name}{{")) || line.starts_with(&format!("{name} "))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// Labelled samples are summed over the label sets that hold every requested pair; a longer
/// series name and an unlabelled twin are told apart.
#[test]
fn test_labeled_sample_matches_label_subsets() -> eyre::Result<()> {
    let body = "# TYPE tn_node_mode_transitions_total counter\n\
                tn_node_mode_transitions_total{to=\"cvv_inactive\",reason=\"outside_gc_window\"} 1\n\
                tn_node_mode_transitions_total{reason=\"epoch_behind\",to=\"cvv_inactive\"} 2\n\
                tn_node_mode_transitions_total{to=\"cvv_active\",reason=\"rejoin\"} 1\n\
                tn_node_mode{mode=\"cvv_active\"} 1\n\
                tn_primary_consensus_exec_lag_rounds 17\n\
                tn_primary_consensus_exec_lag_rounds_max 99\n";
    assert_eq!(labeled_sample(body, MODE_TRANSITIONS, &[TO_INACTIVE])?, Some(3.0));
    assert_eq!(
        labeled_sample(body, MODE_TRANSITIONS, &[TO_INACTIVE, r#"reason="outside_gc_window""#])?,
        Some(1.0)
    );
    assert_eq!(labeled_sample(body, MODE_TRANSITIONS, &[r#"reason="restart_gap""#])?, None);
    assert_eq!(labeled_sample(body, "tn_node_mode", &[r#"mode="cvv_active""#])?, Some(1.0));
    assert_eq!(labeled_sample(body, EXEC_LAG_ROUNDS, &[])?, Some(17.0));
    assert!(labeled_sample("tn_primary_consensus_exec_lag_rounds NaNx\n", EXEC_LAG_ROUNDS, &[])
        .is_err());
    Ok(())
}

// ---- bench5 f3-rejoin ----

/// The validator [`test_restarts_halt_recovers_on_stalled_head`] restarts, demotes and freezes
/// (node 3). It is index 2, the node [`wait_for_downtime`] leaves out of its progress reads.
const HALTED_INACTIVE_NODE: usize = 2;

/// The run index of [`HALTED_INACTIVE_NODE`]'s restarted process, whose log the test reads.
const HALTED_RESTART_RUN: u32 = 1;

/// The validator [`test_restarts_halt_recovers_on_stalled_head`] kills (node 4), which leaves two
/// active members of four, one short of the quorum of three.
const HALTED_KILLED_NODE: usize = 3;

/// Time limit for the restarted [`HALTED_INACTIVE_NODE`] to start and demote itself on the first
/// certificate past its activity window.
const HALT_DEMOTION_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the consensus head must stay unchanged before the committee counts as halted.
///
/// It exceeds `tn_types::REJOIN_STALLED_HEAD_AFTER` (20 s), so the head the inactive member resumes
/// on is old enough for the stalled-head rule, and four times the five-second freshness limit of
/// the usual rejoin rule, which therefore cannot promote it.
const HALT_MIN: Duration = Duration::from_secs(21);

/// Time limit for the halt to set in after the kill: commits of certificates already formed with
/// the killed node's votes can still land.
const HALT_TIMEOUT: Duration = Duration::from_secs(60);

/// Interval between consensus head reads while the test watches the halt.
const HALT_POLL: Duration = Duration::from_millis(500);

/// Time limit, from the inactive member's resume, for the committee to commit again.
///
/// The budget, about 60 s: up to 10 s to fetch the outputs behind the gossiped frontier (fetches
/// from the killed node fail after about 5 s, and a lost fetch is asked for again within two 5 s
/// stalled-head checks), up to one check before the stall clock starts on the replayed head, the
/// 20 s stall plus one check when timer jitter misses the threshold, and about 18 s from the
/// promotion to the first commit, which the restarted primary spends fetching the certificates it
/// needs before it votes. Measured runs took 42 to 53 s.
const STALLED_HEAD_RECOVERY: Duration = Duration::from_secs(90);

/// The line a catching-up CVV logs when the stalled-head rule promotes it.
const STALLED_HEAD_REJOIN_LOG: &str = "rejoining on a stalled consensus head";

/// Prometheus counter of promotions on a stalled consensus head.
const STALLED_HEAD_REJOINS: &str = "tn_executor_stalled_head_rejoins_total";

/// Prometheus counter of the usual rejoin rule's refusals, labelled `reason`.
const REJOIN_BLOCKED: &str = "tn_executor_rejoin_blocked_total";

/// The `reason` label of a refusal because the newest known header is too old.
const STALE_HEAD: &str = r#"reason="stale_head""#;

/// The labels of a promotion in [`MODE_TRANSITIONS`], from either rejoin rule.
const TO_ACTIVE_REJOIN: [&str; 2] = [r#"to="cvv_active""#, r#"reason="rejoin""#];

/// A committee halted below quorum resumes when its inactive member rejoins on the stalled head,
/// with no process restart (SEC-2, issue #1518).
///
/// Four validators, quorum three, `gc_depth` [`RESTART_TEST_GC_DEPTH`]. [`HALTED_INACTIVE_NODE`] is
/// stopped while the other three commit past its activity window and then started again. The new
/// process has no gossip backlog: the first certificate it sees is at the committee's frontier,
/// past its window, and demotes it to `CvvInactive`. It is frozen with SIGSTOP at once, so it
/// cannot catch up while the head is fresh, and the other three commit once more, so that a
/// consensus output reaches it after its demotion. [`HALTED_KILLED_NODE`] is then killed: two
/// active members remain, and the consensus head of nodes 1 and 2 stays unchanged for
/// [`HALT_MIN`]. The inactive member is resumed with SIGCONT, the same process: it replays to the
/// stalled head, the usual rule refuses the head as stale, and after watching it stall it promotes
/// itself; the committee commits again within [`STALLED_HEAD_RECOVERY`] and a transfer sent to
/// node 1 executes on node 3.
///
/// The first stop is a restart, not a freeze: a node frozen while the others commit handles the
/// gossip buffered meanwhile once resumed, oldest first and each certificate inside its window,
/// and a certificate fetch can lift its committed round to the frontier before the first frontier
/// certificate arrives, so it never demotes (one run in three). The commit after the freeze is
/// needed because an inactive member learns the consensus head only from gossip, and the restarted
/// node can demote before any consensus output reached it (two runs in five without it).
///
/// The test checks the restarted process's counters and log: one stalled-head promotion, one
/// rejoin transition (so the usual rule never promoted), at least one `stale_head` refusal,
/// exactly one demotion, and one `rejoining on a stalled consensus head` line, logged after it
/// replayed the halted head; nodes 1 and 2 count no demotion.
///
/// This fails without the stalled-head rule: an inactive CVV checked readiness only after an
/// output, and only on a head under five seconds old, so the resumed node replays to the halted
/// head, refuses it as stale and stays inactive, and the committee never commits again.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_halt_recovers_on_stalled_head() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let test = "restarts_halt_recovers_on_stalled_head";
    let tmp_guard = tempfile::TempDir::new()?;
    let temp_path = tmp_guard.path().to_path_buf();
    config_local_testnet_with_gc_depth(
        &temp_path,
        Some("restart_test".to_string()),
        None,
        Some(RESTART_TEST_GC_DEPTH),
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let port =
        || get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no port available"));
    let nodes = (0..4)
        .map(|_| Ok((port()?, format!("127.0.0.1:{}", port()?))))
        .collect::<eyre::Result<Vec<(u16, String)>>>()?;
    let client_urls = <[String; 4]>::try_from(
        nodes
            .iter()
            .map(|(rpc_port, _)| format!("http://127.0.0.1:{rpc_port}"))
            .collect::<Vec<_>>(),
    )
    .map_err(|_| eyre::eyre!("expected four rpc urls"))?;
    let mut guard = ProcessGuard::empty();
    nodes.iter().enumerate().for_each(|(i, (rpc_port, metrics_addr))| {
        let args = ["--metrics", metrics_addr.as_str()];
        guard.push(start_validator_with_args(i, bin, &temp_path, *rpc_port, test, 0, &args));
    });

    let checked = check_halt_recovers_on_stalled_head(
        &mut guard,
        bin,
        &temp_path,
        &nodes,
        &client_urls,
        test,
    );
    // a frozen node handles the teardown's sigterm only once it runs again; the guard holds the
    // restarted process once the test restarted it
    let resumed = guard
        .get_mut(HALTED_INACTIVE_NODE)
        .map(|child| pid_of(child).and_then(|pid| Ok(signal::kill(pid, Signal::SIGCONT)?)));
    if let Some(Err(e)) = resumed {
        error!(target: "restart-test", ?e, "failed to resume the frozen validator before teardown");
    }
    match checked {
        Ok(summary) => {
            guard.finish();
            eprintln!("{test}: {summary}");
            Ok(())
        }
        Err(e) => {
            guard.kill_all();
            Err(e.wrap_err(format!(
                "halted committee did not resume on a stalled head, check logs in test_logs/{test}/"
            )))
        }
    }
}

/// The steps and checks of [`test_restarts_halt_recovers_on_stalled_head`]. `nodes` holds each
/// validator's RPC port and metrics address. [`HALTED_INACTIVE_NODE`] is killed and its restarted
/// process replaces it in `guard` (RPC port kept, a fresh metrics address); [`HALTED_KILLED_NODE`]
/// is taken out of `guard` and killed. Returns the measured times and counter values for the
/// test's summary line.
fn check_halt_recovers_on_stalled_head(
    guard: &mut ProcessGuard,
    bin: &'static TestBinary,
    temp_path: &Path,
    nodes: &[(u16, String)],
    client_urls: &[String; 4],
    test: &str,
) -> eyre::Result<String> {
    let node = |index: usize| index + 1;
    let inactive_url = &client_urls[HALTED_INACTIVE_NODE];
    let inactive_rpc_port = nodes
        .get(HALTED_INACTIVE_NODE)
        .map(|(rpc_port, _)| *rpc_port)
        .ok_or_else(|| eyre::eyre!("missing node {}", node(HALTED_INACTIVE_NODE)))?;
    network_advancing(client_urls)?;
    wait_until_blocking(Duration::from_secs(45), "all four validators commit", || {
        Ok(client_urls
            .iter()
            .all(|url| get_latest_consensus_header_number(url).is_ok_and(|number| number > 0)))
    })?;

    // the other three commit past the stopped node's activity window
    kill_validator(guard, client_urls, HALTED_INACTIVE_NODE)?;
    wait_for_downtime(client_urls, RESTART_TEST_DOWNTIME_SECS)?;

    // restarted, the node has no gossip backlog: the first certificate it sees is far past its
    // window and demotes it; it is frozen as soon as it is inactive, before it can catch up to a
    // head the usual rule calls fresh
    let metrics_port = get_available_tcp_port("127.0.0.1")
        .ok_or_else(|| eyre::eyre!("no metrics port available for the restarted validator"))?;
    let inactive_metrics = format!("127.0.0.1:{metrics_port}");
    guard.replace(
        HALTED_INACTIVE_NODE,
        start_validator_with_args(
            HALTED_INACTIVE_NODE,
            bin,
            temp_path,
            inactive_rpc_port,
            test,
            HALTED_RESTART_RUN,
            &["--metrics", &inactive_metrics],
        ),
    );
    let restarted_at = Instant::now();
    let inactive_pid = guard
        .get_mut(HALTED_INACTIVE_NODE)
        .map(|child| pid_of(child))
        .ok_or_else(|| eyre::eyre!("missing restarted node {}", node(HALTED_INACTIVE_NODE)))??;
    wait_until_blocking(
        HALT_DEMOTION_TIMEOUT,
        &format!("node {} to demote itself after its restart", node(HALTED_INACTIVE_NODE)),
        || Ok(get_node_mode(inactive_url).is_ok_and(|mode| mode == NodeMode::CvvInactive)),
    )?;
    signal::kill(inactive_pid, Signal::SIGSTOP)?;
    let demoted_after = restarted_at.elapsed();

    // an inactive member learns the consensus head only from gossip, and the restarted node can
    // demote before any consensus output reached it: one more commit of the three active members
    // is gossiped to it while it is frozen, and it reads that output when it resumes
    let frozen_head = get_latest_consensus_header_number(&client_urls[0])?;
    wait_until_blocking(
        Duration::from_secs(30),
        &format!(
            "nodes 1, 2 and 4 to commit past consensus head {frozen_head} while node {} is frozen",
            node(HALTED_INACTIVE_NODE)
        ),
        || {
            Ok(get_latest_consensus_header_number(&client_urls[0])
                .is_ok_and(|number| number > frozen_head))
        },
    )?;

    kill_validator(guard, client_urls, HALTED_KILLED_NODE)?;

    // nodes 1 and 2 cannot certify alone: the head must stay put
    let block_before = get_block_number(&client_urls[0])?;
    let (halt_head, halt_started) = wait_for_halt(&client_urls[..2])?;
    let halted_for = halt_started.elapsed();
    let block_halted = get_block_number(&client_urls[0])?;
    eyre::ensure!(
        block_halted == block_before,
        "node 1's block number moved from {block_before} to {block_halted} during the halt at \
         consensus head {halt_head}"
    );

    // the inactive member resumes on a head older than the usual rule accepts; nothing restarts
    signal::kill(inactive_pid, Signal::SIGCONT)?;
    let resumed = Instant::now();
    wait_until_blocking(
        STALLED_HEAD_RECOVERY,
        &format!("node 1 to commit past the halted consensus head {halt_head}"),
        || {
            Ok(get_latest_consensus_header_number(&client_urls[0])
                .is_ok_and(|number| number > halt_head))
        },
    )?;
    let halt_to_commit = halt_started.elapsed();
    let resume_to_commit = resumed.elapsed();
    wait_until_blocking(
        Duration::from_secs(30),
        &format!("nodes 1-3 to commit past the halted consensus head {halt_head}"),
        || {
            Ok(client_urls[..3].iter().all(|url| {
                get_latest_consensus_header_number(url).is_ok_and(|number| number > halt_head)
            }))
        },
    )?;
    wait_for_node_mode(inactive_url, NodeMode::CvvActive)?;

    // blocks execute again on nodes 1-3
    let key = get_key("test-source");
    let to_account = address_from_word("testing");
    send_and_confirm(&client_urls[0], inactive_url, &key, to_account, 0)?;
    let balance = get_balance(inactive_url, &to_account.to_string(), 1)?;
    for (index, url) in client_urls[..2].iter().enumerate() {
        let peer_balance = get_balance_above_with_retry(url, &to_account.to_string(), balance - 1)?;
        eyre::ensure!(
            peer_balance == balance,
            "node {} reads a balance of {peer_balance}, node {} {balance}",
            node(index),
            node(HALTED_INACTIVE_NODE)
        );
    }
    let blocks = client_urls[..3]
        .iter()
        .map(|url| get_block_number(url))
        .collect::<eyre::Result<Vec<_>>>()?;
    eyre::ensure!(
        blocks.iter().all(|block| *block > block_halted),
        "nodes 1-3 are at blocks {blocks:?}, not past the halted block {block_halted}"
    );

    // node 3 rejoined once, on the stalled-head rule, after the usual rule refused the old head
    let body = scrape_metrics(&inactive_metrics)?;
    let stalled_rejoins = labeled_sample(&body, STALLED_HEAD_REJOINS, &[])?;
    let rejoins = labeled_sample(&body, MODE_TRANSITIONS, &TO_ACTIVE_REJOIN)?;
    let demotions = labeled_sample(&body, MODE_TRANSITIONS, &[TO_INACTIVE])?;
    let stale_head = labeled_sample(&body, REJOIN_BLOCKED, &[STALE_HEAD])?;
    eyre::ensure!(
        stalled_rejoins == Some(1.0)
            && rejoins == Some(1.0)
            && demotions == Some(1.0)
            && stale_head.is_some_and(|refusals| refusals >= 1.0),
        "node {}: {STALLED_HEAD_REJOINS} {stalled_rejoins:?}, rejoin transitions {rejoins:?}, \
         demotions {demotions:?} ({}), stale-head refusals {stale_head:?} ({})",
        node(HALTED_INACTIVE_NODE),
        samples_of(&body, MODE_TRANSITIONS),
        samples_of(&body, REJOIN_BLOCKED)
    );
    let lines = node_log_lines(test, HALTED_INACTIVE_NODE, HALTED_RESTART_RUN)?;
    let stalled_lines =
        lines.iter().filter(|line| line.contains(STALLED_HEAD_REJOIN_LOG)).collect::<Vec<_>>();
    let usual_lines = lines.iter().filter(|line| line.contains(REJOIN_LOG)).count();
    let head_age_ms = stalled_lines.first().and_then(|line| log_field(line, "head_age_ms"));
    let replayed = stalled_lines.first().and_then(|line| log_field(line, "replayed_number"));
    eyre::ensure!(
        stalled_lines.len() == 1 && usual_lines == 0,
        "node {} logged {} `{STALLED_HEAD_REJOIN_LOG}` lines and {usual_lines} `{REJOIN_LOG}` \
         lines, the first stalled-head line: {:?}",
        node(HALTED_INACTIVE_NODE),
        stalled_lines.len(),
        stalled_lines.first()
    );
    eyre::ensure!(
        head_age_ms
            .is_some_and(|age| u128::from(age) >= tn_types::REJOIN_STALLED_HEAD_AFTER.as_millis()),
        "node {} promoted on a head {head_age_ms:?} ms old: {:?}",
        node(HALTED_INACTIVE_NODE),
        stalled_lines.first()
    );
    eyre::ensure!(
        replayed == Some(halt_head),
        "node {} promoted after replaying to {replayed:?}, not to the halted consensus head \
         {halt_head}: {:?}",
        node(HALTED_INACTIVE_NODE),
        stalled_lines.first()
    );

    // nodes 1 and 2 were never behind
    for (index, (_, addr)) in nodes[..2].iter().enumerate() {
        let body = scrape_metrics(addr)?;
        let demotions = labeled_sample(&body, MODE_TRANSITIONS, &[TO_INACTIVE])?.unwrap_or(0.0);
        let stalled_rejoins = labeled_sample(&body, STALLED_HEAD_REJOINS, &[])?.unwrap_or(0.0);
        eyre::ensure!(
            demotions == 0.0 && stalled_rejoins == 0.0,
            "node {} counted {demotions} demotions ({}) and {stalled_rejoins} stalled-head rejoins",
            node(index),
            samples_of(&body, MODE_TRANSITIONS)
        );
    }

    Ok(format!(
        "node {} demoted {demoted_after:?} after its restart; consensus head {halt_head} halted \
         {halted_for:?} before node {} resumed; first commit {halt_to_commit:?} after the halt \
         began, {resume_to_commit:?} after the resume; promoted on a head {head_age_ms:?} ms old; \
         node {} counters: {STALLED_HEAD_REJOINS} {stalled_rejoins:?}, rejoin transitions \
         {rejoins:?}, demotions {demotions:?}, stale-head refusals {stale_head:?}; blocks {blocks:?}",
        node(HALTED_INACTIVE_NODE),
        node(HALTED_INACTIVE_NODE),
        node(HALTED_INACTIVE_NODE)
    ))
}

/// Take validator `index` out of `guard`, stop it, and check that its RPC no longer answers.
fn kill_validator(
    guard: &mut ProcessGuard,
    client_urls: &[String; 4],
    index: usize,
) -> eyre::Result<()> {
    let mut child = guard.take(index).ok_or_else(|| eyre::eyre!("missing node {}", index + 1))?;
    kill_child(&mut child);
    let rpc: eyre::Result<String> =
        call_rpc(&client_urls[index], "eth_blockNumber", rpc_params![], 0, "killed validator");
    eyre::ensure!(rpc.is_err(), "node {} serves RPC after the kill", index + 1);
    Ok(())
}

/// The process id of `child`, for signals.
fn pid_of(child: &Child) -> eyre::Result<Pid> {
    Ok(Pid::from_raw(i32::try_from(child.id())?))
}

/// Wait until the newest consensus header any of `client_urls` reports has stayed unchanged for
/// [`HALT_MIN`], within [`HALT_TIMEOUT`]. Returns that header's number and when the test first
/// read it, which is when the halt began to within [`HALT_POLL`].
fn wait_for_halt(client_urls: &[String]) -> eyre::Result<(u64, Instant)> {
    let head = || {
        client_urls
            .iter()
            .map(|url| get_latest_consensus_header_number(url))
            .collect::<eyre::Result<Vec<_>>>()
            .map(|numbers| numbers.into_iter().max().unwrap_or_default())
    };
    let start = Instant::now();
    let mut halted = (head()?, Instant::now());
    loop {
        if halted.1.elapsed() >= HALT_MIN {
            return Ok(halted);
        }
        eyre::ensure!(
            start.elapsed() < HALT_TIMEOUT,
            "the consensus head of {client_urls:?} kept moving for {HALT_TIMEOUT:?} with two \
             active members, last at {}",
            halted.0
        );
        std::thread::sleep(HALT_POLL);
        let now = head()?;
        if now != halted.0 {
            halted = (now, Instant::now());
        }
    }
}

/// The validator [`test_restarts_frozen_validator_two_epochs_behind_catches_up`] freezes.
const FROZEN_NODE: usize = 2;

/// Epoch duration (seconds) for [`test_restarts_frozen_validator_two_epochs_behind_catches_up`],
/// the shortest the restart tests run.
const FROZEN_EPOCH_SECS: u32 = 5;

/// The earliest epoch the frozen validator is frozen in. By then epoch 0 has closed with all four
/// validators, and the frozen epoch is not epoch 0, whose record a validator left behind keeps back
/// by design (issue #1968).
const FREEZE_FROM_EPOCH: Epoch = 2;

/// How many epochs past the frozen one the other three close before it resumes. Two put it out of
/// reach of the certificates of the epoch after its own; the third gives the records of the
/// skipped epochs time to be certified.
const FROZEN_EPOCHS: Epoch = 3;

/// Time limit for the other three to close [`FROZEN_EPOCHS`] epochs past the frozen one: about
/// 13 to 18 s of [`FROZEN_EPOCH_SECS`] s epochs, with room for a loaded host.
const FREEZE_TIMEOUT: Duration = Duration::from_secs(60);

/// Time limit, from the resume, for the frozen validator to reach its peers' epoch and block.
///
/// A healthy catch-up needs the record collector's next pass (it runs every few seconds), the exit
/// from the running epoch, the replay of the idle epochs missed, and one more epoch to be level
/// again: well under 45 s. The limit is twice that and keeps a failing run under three minutes.
const FROZEN_CATCH_UP: Duration = Duration::from_secs(90);

/// Interval between reads while the test waits for the resumed validator.
const FROZEN_POLL: Duration = Duration::from_millis(500);

/// The info line the record collector logs as it keeps a peer's record of the running epoch until
/// the local consensus chain reaches that record's final consensus (`collect_epoch_records`).
/// Since the fix for issue #1968 it does so only in epoch 0. The test does not check these lines:
/// it counts them for its summary and its failure message.
const KEPT_RUNNING_RECORD_LOG: &str = "kept the record of the running epoch";

/// The warn line `run_epoch` logs as it leaves an epoch that a certified record shows closed.
const LEFT_CLOSED_EPOCH_LOG: &str =
    "a certified epoch record shows the running epoch already closed on the network; leaving it \
     to catch up";

/// A node's registry epoch and latest block number.
#[derive(Clone, Copy, Debug)]
struct EpochHeight {
    /// The current epoch in the node's `ConsensusRegistry` state.
    epoch: Epoch,
    /// The node's latest block number.
    block: u64,
}

/// The registry epoch and latest block number `url` reports.
async fn epoch_height(url: &str) -> eyre::Result<EpochHeight> {
    let provider = ProviderBuilder::new().connect_http(url.parse()?);
    let epoch = current_epoch(&provider).await?.epoch_id;
    let block = get_block_number(url)?;
    Ok(EpochHeight { epoch, block })
}

/// `level` as `epoch E block B`, or the error that stood in for it.
fn describe_epoch_height(level: &eyre::Result<EpochHeight>) -> String {
    level.as_ref().map_or_else(
        |e| format!("no answer ({e})"),
        |level| format!("epoch {} block {}", level.epoch, level.block),
    )
}

/// How many [`KEPT_RUNNING_RECORD_LOG`] and [`LEFT_CLOSED_EPOCH_LOG`] lines the frozen validator's
/// log of `test` holds.
fn frozen_log_counts(test: &str) -> String {
    node_log_lines(test, FROZEN_NODE, 0).map_or_else(
        |e| format!("its log is unreadable ({e})"),
        |log| {
            let count = |text: &str| log.iter().filter(|line| line.contains(text)).count();
            format!(
                "its log holds {} `{KEPT_RUNNING_RECORD_LOG}` lines and {} `leaving it to catch \
                 up` lines",
                count(KEPT_RUNNING_RECORD_LOG),
                count(LEFT_CLOSED_EPOCH_LOG)
            )
        },
    )
}

/// An active validator that its peers left two or more epochs behind catches up with them, with no
/// process restart (issue #1968).
///
/// Four validators run [`FROZEN_EPOCH_SECS`] s epochs. Once all four are `CvvActive` in epoch
/// [`FREEZE_FROM_EPOCH`] or later, [`FROZEN_NODE`] is frozen with SIGSTOP inside its epoch E. The
/// other three are a quorum: they close E and the epochs after it until they run epoch
/// E + [`FROZEN_EPOCHS`], and each serves verified records of epochs E to E + 2. The frozen node is
/// then resumed with SIGCONT, the same process. Within [`FROZEN_CATCH_UP`] it must report the
/// registry epoch and the block number of its peers in one epoch and again after they close it; it
/// must then be `CvvActive` and hold the same blocks.
///
/// Resumed, the node finds it is behind, replays the epochs it missed as `CvvInactive`, and rejoins
/// as `CvvActive` once it reaches its peers' newest consensus output. The resume follows the
/// certificate of record E + 2, early in epoch E + [`FROZEN_EPOCHS`], and the replay takes a few
/// seconds, so the node reaches that epoch about when its peers close it and can rejoin it on a
/// consensus chain short of its final consensus. Its peers have moved on, and it cannot verify
/// their certificates without that epoch's record, so only a certified record of a later epoch
/// moves it on: `run_epoch` leaves an epoch that such a record shows closed. Before the fix for
/// issue #1968 the record collector (`collect_epoch_records`) kept the peers' record of the
/// running epoch until the local consensus chain reached its final consensus, which it never did,
/// and never asked for the next record, so the node stayed in that epoch while its peers ran on.
/// A node that rejoins inside a live epoch never meets that stall, so this test shows it only
/// when the rejoin falls at the epoch's close. The failure message says in which epoch the node
/// was level with its peers and counts its [`KEPT_RUNNING_RECORD_LOG`] and
/// [`LEFT_CLOSED_EPOCH_LOG`] lines.
#[test]
#[ignore = "should not run with a default cargo test, run restart tests as seperate step"]
fn test_restarts_frozen_validator_two_epochs_behind_catches_up() -> eyre::Result<()> {
    let _permit = super::common::acquire_test_permit();
    let test = "restarts_frozen_two_epochs";
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build()?;
    let tmp_guard = tempfile::TempDir::new()?;
    let temp_path = tmp_guard.path();
    config_local_testnet_with_gc_depth_and_epoch_duration(
        temp_path,
        Some("restart_test".to_string()),
        None,
        RESTART_TEST_GC_DEPTH,
        FROZEN_EPOCH_SECS,
    )?;
    let bin = e2e_tests::get_telcoin_network_binary();
    let mut guard = ProcessGuard::empty();
    let mut rpc_urls: [String; 4] = Default::default();
    for (instance, url) in rpc_urls.iter_mut().enumerate() {
        let rpc_port =
            get_available_tcp_port("127.0.0.1").ok_or_else(|| eyre::eyre!("no free local port"))?;
        *url = format!("http://127.0.0.1:{rpc_port}");
        guard.push(start_validator(instance, bin, temp_path, rpc_port, test, 0));
    }

    let checked = runtime.block_on(check_frozen_validator_catches_up(&mut guard, &rpc_urls, test));
    // a frozen node handles the teardown's sigterm only once it runs again
    let resumed = guard
        .get_mut(FROZEN_NODE)
        .map(|child| pid_of(child).and_then(|pid| Ok(signal::kill(pid, Signal::SIGCONT)?)));
    if let Some(Err(e)) = resumed {
        error!(target: "restart-test", ?e, "failed to resume the frozen validator before teardown");
    }
    match checked {
        Ok(summary) => {
            guard.finish();
            eprintln!("{test}: {summary}");
            Ok(())
        }
        Err(e) => {
            guard.kill_all();
            Err(e.wrap_err(format!(
                "the validator left behind did not catch up, check logs in test_logs/{test}/"
            )))
        }
    }
}

/// The steps and checks of [`test_restarts_frozen_validator_two_epochs_behind_catches_up`]: freeze
/// [`FROZEN_NODE`] of `guard` with SIGSTOP, resume it with SIGCONT, and wait for it to reach its
/// peers. Returns the measured times and epochs for the test's summary line.
async fn check_frozen_validator_catches_up(
    guard: &mut ProcessGuard,
    rpc_urls: &[String; 4],
    test: &str,
) -> eyre::Result<String> {
    let frozen_url = &rpc_urls[FROZEN_NODE];
    let peers = (0..rpc_urls.len()).filter(|&index| index != FROZEN_NODE).collect::<Vec<_>>();
    let providers = rpc_urls
        .iter()
        .map(|url| Ok(ProviderBuilder::new().connect_http(url.parse()?)))
        .collect::<eyre::Result<Vec<_>>>()?;
    futures::future::try_join_all(providers.iter().map(wait_for_rpc)).await?;

    // every validator is active and past epoch 0's close
    for provider in &providers {
        wait_for_epoch_at_least(provider, FREEZE_FROM_EPOCH).await?;
    }
    for url in rpc_urls {
        wait_for_node_mode(url, NodeMode::CvvActive)?;
    }

    // freeze inside an epoch, away from its boundaries as the block clock measures them
    let frozen_pid = guard
        .get_mut(FROZEN_NODE)
        .map(|child| pid_of(child))
        .ok_or_else(|| eyre::eyre!("validator-{} is not running", FROZEN_NODE + 1))??;
    let frozen_epoch = wait_for_mid_epoch(&providers[FROZEN_NODE], frozen_url).await?.epoch_id;
    signal::kill(frozen_pid, Signal::SIGSTOP)?;
    let frozen_at = Instant::now();
    let peers_epoch = frozen_epoch + FROZEN_EPOCHS;

    // the other three are a quorum and close the frozen epoch and the next ones without it
    let peers_closed = async {
        for &index in &peers {
            wait_for_epoch_at_least(&providers[index], peers_epoch).await?;
        }
        Ok::<(), eyre::Report>(())
    };
    tokio::time::timeout(FREEZE_TIMEOUT, peers_closed).await.map_err(|_| {
        eyre::eyre!(
            "the validators other than validator-{} did not reach epoch {peers_epoch} within \
             {FREEZE_TIMEOUT:?} of its freeze in epoch {frozen_epoch}",
            FROZEN_NODE + 1
        )
    })??;
    // the records that show the frozen epoch closed are certified and served
    for &index in &peers {
        for epoch in frozen_epoch..peers_epoch {
            fetch_verified_epoch_record(&rpc_urls[index], epoch, BOUNDARY_WINDOW_RECORD_SECS)
                .await?;
        }
    }
    let frozen_for = frozen_at.elapsed();

    // the same process resumes, still active in the frozen epoch. It is level once it reports the
    // epoch and the block of every peer, and it has caught up once it is level again after the
    // peers close that epoch: a node that reaches them only as they close an epoch and stays
    // there fails
    signal::kill(frozen_pid, Signal::SIGCONT)?;
    let resumed = Instant::now();
    let deadline = resumed + FROZEN_CATCH_UP;
    let mut first_level: Option<(Epoch, Duration)> = None;
    let (first_epoch, first_after, caught_up_in) = loop {
        let mut peer_levels = Vec::with_capacity(peers.len());
        for &index in &peers {
            peer_levels.push((index, epoch_height(&rpc_urls[index]).await));
        }
        let frozen_level = epoch_height(frozen_url).await;
        let level_in = frozen_level.as_ref().ok().and_then(|frozen| {
            peer_levels
                .iter()
                .all(|(_, peer)| {
                    peer.as_ref()
                        .is_ok_and(|peer| frozen.epoch >= peer.epoch && frozen.block >= peer.block)
                })
                .then_some(frozen.epoch)
        });
        match (level_in, first_level) {
            (Some(epoch), Some((first, first_after))) if epoch > first => {
                break (first, first_after, epoch)
            }
            (Some(epoch), None) => first_level = Some((epoch, resumed.elapsed())),
            _ => {}
        }
        if Instant::now() >= deadline {
            let mode = get_node_mode(frozen_url)
                .map_or_else(|e| format!("unknown ({e})"), |mode| format!("{mode:?}"));
            let peer_levels = peer_levels
                .iter()
                .map(|(index, level)| {
                    format!("validator-{} {}", index + 1, describe_epoch_height(level))
                })
                .collect::<Vec<_>>()
                .join(", ");
            let level_note = first_level.map_or_else(
                || "it was never level with them".to_string(),
                |(epoch, after)| {
                    format!(
                        "it was level with them only in epoch {epoch}, {after:?} after its SIGCONT"
                    )
                },
            );
            return Err(eyre::eyre!(
                "validator-{}, frozen in epoch {frozen_epoch}, did not catch up with its peers \
                 within {FROZEN_CATCH_UP:?} of its SIGCONT: it reports {} in mode {mode}, its \
                 peers report {peer_levels}; {level_note}; {}",
                FROZEN_NODE + 1,
                describe_epoch_height(&frozen_level),
                frozen_log_counts(test)
            ));
        }
        tokio::time::sleep(FROZEN_POLL).await;
    };
    let caught_up_after = resumed.elapsed();

    wait_for_node_mode(frozen_url, NodeMode::CvvActive)?;
    test_blocks_same(rpc_urls)?;

    Ok(format!(
        "validator-{} frozen in epoch {frozen_epoch} for {frozen_for:?} while its peers reached \
         epoch {peers_epoch}; level with them in epoch {first_epoch} {first_after:?} after its \
         SIGCONT and again in epoch {caught_up_in} {caught_up_after:?} after it; {}",
        FROZEN_NODE + 1,
        frozen_log_counts(test)
    ))
}
