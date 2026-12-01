//! Main binary for TN CLI

use telcoin_network_cli::{
    cli::{exit_status, Cli},
    passphrase::get_bls_passphrase_from_env,
    NoArgs,
};
use tn_node::launch_node;

fn main() {
    // Must be the first statement of main: reads and clears TN_BLS_PASSPHRASE
    // before any threads exist (see `get_bls_passphrase_from_env`).
    let preloaded = get_bls_passphrase_from_env();
    // Seeds reth's transaction pool defaults, then parses (see `Cli::parse_args`). The seeding
    // has to precede the parse: clap resolves `--txpool.max-account-slots` and
    // `--txpool.minimal-protocol-fee` against those defaults.
    let cli = Cli::<NoArgs>::parse_args();

    let passphrase = cli.resolve_bls_passphrase(preloaded).unwrap_or_else(|err| {
        eprintln!("{err}");
        std::process::exit(1);
    });

    if let Err(err) = cli.run(passphrase, |builder, _, tn_datadir, key_config, version| {
        launch_node(builder, tn_datadir, key_config, version)
    }) {
        eprintln!("Error: {err:?}");
        // a fork stop exits with its own status, so a supervisor can leave it stopped
        std::process::exit(exit_status(&err));
    }
}
