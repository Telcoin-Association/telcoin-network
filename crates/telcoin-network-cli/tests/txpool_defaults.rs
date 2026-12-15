//! Pins how `--txpool.max-account-slots` and `--txpool.minimal-protocol-fee` resolve.
//!
//! Reth reads the clap defaults for those flags out of a process-wide `OnceLock` whose first read
//! fixes them for the life of the process, so these assertions only mean something in a process
//! where nothing built a clap command before the seeding call. That is why they live in their own
//! integration test binary rather than beside the other CLI tests: every test here seeds the same
//! values before it parses, so any interleaving of these tests yields the same lock contents, while
//! a sibling in the library test binary (`Cli::command()` in `test_parse_help_all_subcommands`,
//! for one) could take the lock first and make the default-value assertion vacuous.

#![allow(unused_crate_dependencies)]

use telcoin_network_cli::{
    cli::{Cli, Commands},
    NoArgs,
};
use tn_reth::TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER;
use tn_types::MIN_PROTOCOL_BASE_FEE;

/// Reth's own per-sender slot default, which TN's default replaces.
///
/// Hard-coded rather than imported so the test still fails if TN's default is ever changed to
/// coincide with reth's, which would silently make the "explicit 16" case indistinguishable from
/// an unset flag again.
const RETH_MAX_ACCOUNT_SLOTS_PER_SENDER: usize = 16;

/// Parse a node command and report the per-sender slot limit it resolved to.
///
/// Goes through the crate's own parse entry point rather than seeding the defaults directly, so
/// these tests also fail if that entry point ever stops seeding them.
fn resolved_max_account_slots(args: &[&str]) -> Option<usize> {
    let cli = Cli::<NoArgs>::try_parse_args_from(args).ok()?;
    match cli.command {
        Commands::Node(node) => Some(node.reth.txpool.max_account_slots),
        Commands::Db(_) | Commands::Genesis(_) | Commands::Keytool(_) => None,
    }
}

/// Parse a node command and report the pool's minimal protocol fee it resolved to.
///
/// Uses the same parse entry point as [`resolved_max_account_slots`], for the same reason.
fn resolved_minimal_protocol_fee(args: &[&str]) -> Option<u64> {
    let cli = Cli::<NoArgs>::try_parse_args_from(args).ok()?;
    match cli.command {
        Commands::Node(node) => Some(node.reth.txpool.minimal_protocol_basefee),
        Commands::Db(_) | Commands::Genesis(_) | Commands::Keytool(_) => None,
    }
}

/// With the flag absent, the operator gets Telcoin Network's raised default.
#[test]
fn absent_flag_resolves_to_tn_default() {
    assert_eq!(
        resolved_max_account_slots(&["tn", "node"]),
        Some(TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER)
    );
}

/// An explicit reth-standard 16 is honored rather than promoted to the TN default.
///
/// This is the case that regressed: while the TN default was applied by comparing the parsed value
/// against reth's default constant, an operator-supplied 16 was indistinguishable from an unset
/// flag and was silently rewritten to 256.
#[test]
fn explicit_reth_default_is_honored() {
    assert_eq!(
        resolved_max_account_slots(&["tn", "node", "--txpool.max-account-slots", "16"]),
        Some(RETH_MAX_ACCOUNT_SLOTS_PER_SENDER)
    );
}

/// The underscore alias reaches the same value as the dashed form.
#[test]
fn explicit_reth_default_is_honored_via_alias() {
    assert_eq!(
        resolved_max_account_slots(&["tn", "node", "--txpool.max_account_slots", "16"]),
        Some(RETH_MAX_ACCOUNT_SLOTS_PER_SENDER)
    );
}

/// A value that never collided with either default keeps working.
#[test]
fn explicit_other_value_is_honored() {
    assert_eq!(
        resolved_max_account_slots(&["tn", "node", "--txpool.max-account-slots", "32"]),
        Some(32)
    );
}

/// The two defaults must stay distinct, or the flag cannot express reth's value.
#[test]
fn tn_default_differs_from_reth_default() {
    assert_ne!(TN_TXPOOL_MAX_ACCOUNT_SLOTS_PER_SENDER, RETH_MAX_ACCOUNT_SLOTS_PER_SENDER);
}

/// With the flag absent, the pool refuses fee caps below the protocol's minimum base fee.
#[test]
fn absent_minimal_protocol_fee_resolves_to_min_protocol_base_fee() {
    assert_eq!(resolved_minimal_protocol_fee(&["tn", "node"]), Some(MIN_PROTOCOL_BASE_FEE));
}

/// An explicit `--txpool.minimal-protocol-fee` is used as given, with no clamp to
/// [`MIN_PROTOCOL_BASE_FEE`] in either direction.
#[test]
fn explicit_minimal_protocol_fee_is_used_as_given() {
    for fee in [MIN_PROTOCOL_BASE_FEE - 1, MIN_PROTOCOL_BASE_FEE + 1] {
        let flag = fee.to_string();
        assert_eq!(
            resolved_minimal_protocol_fee(&["tn", "node", "--txpool.minimal-protocol-fee", &flag]),
            Some(fee),
            "explicit minimal protocol fee {fee}"
        );
    }
}

/// Preserve operator policy through the node command's flattened arguments (#1340).
///
/// Admission, expiry and unsupported-policy rejection are exercised against the production
/// pool constructor in tn-reth's `txn_pool::config_tests`.
#[test]
fn operator_pool_flags_survive_node_parsing() {
    let resolved = Cli::<NoArgs>::try_parse_args_from([
        "tn",
        "node",
        "--txpool.max-tx-input-bytes",
        "256",
        "--txpool.max-tx-gas",
        "21000",
        "--txpool.minimum-priority-fee",
        "1",
        "--txpool.lifetime",
        "60",
    ])
    .ok()
    .and_then(|cli| match cli.command {
        Commands::Node(node) => Some((
            node.reth.txpool.max_tx_input_bytes,
            node.reth.txpool.max_tx_gas_limit,
            node.reth.txpool.minimum_priority_fee,
            node.reth.txpool.max_queued_lifetime,
        )),
        Commands::Db(_) | Commands::Genesis(_) | Commands::Keytool(_) => None,
    });
    assert_eq!(resolved, Some((256, Some(21_000), Some(1), std::time::Duration::from_secs(60))));
}
