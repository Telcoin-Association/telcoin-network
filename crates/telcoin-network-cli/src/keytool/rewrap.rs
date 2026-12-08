//! `rewrap` subcommand: change the passphrase of the encrypted BLS key (`bls.kw`).
//!
//! Without it a lost or leaked passphrase meant a new BLS key, and a staked validator cannot
//! replace its key. The key, `node-info.yaml` and the on-chain registration stay as they are;
//! only the passphrase that wraps `bls.kw` changes.

use clap::Args;
use std::io::Write;
use tn_config::{KeyConfig, PidLock, TelcoinDirs, BLS_WRAPPED_KEYFILE, BLS_WRAPPED_KEYFILE_BACKUP};
use tn_types::BlsPublicKey;
use zeroize::Zeroizing;

/// Re-encrypt the BLS key under a new passphrase.
///
/// The current passphrase comes from `--bls-passphrase-source` as for every other command. The
/// new one is the second line of stdin with `stdin`, and is prompted twice on the terminal with
/// `ask`, `env` and `credential`. The previous file is kept as `node-keys/bls.kw.bak` until the
/// node next starts with the new passphrase. Refused while a node runs on the datadir.
#[derive(Debug, Clone, Args)]
pub struct RewrapArgs;

impl RewrapArgs {
    /// Rewrap the key in `dir`: open it with `passphrase`, then wrap it under the passphrase
    /// `new_passphrase` returns (called only after the current one opened the key), and report
    /// to `out`.
    pub fn execute<TND: TelcoinDirs>(
        &self,
        dir: &TND,
        passphrase: Option<Zeroizing<String>>,
        new_passphrase: impl FnOnce() -> eyre::Result<Zeroizing<String>>,
        out: &mut impl Write,
    ) -> eyre::Result<()> {
        let passphrase = current_passphrase(passphrase)?;
        let _lock = lock_datadir(dir)?;
        let public_key = KeyConfig::rewrap(dir, passphrase, new_passphrase)?;
        report(dir, &public_key, out)
    }

    /// Test-only twin of [`Self::execute`] that wraps the key with an intentionally weak PBKDF2
    /// round count. NEVER call this outside tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn execute_insecure<TND: TelcoinDirs>(
        &self,
        dir: &TND,
        passphrase: Option<Zeroizing<String>>,
        new_passphrase: impl FnOnce() -> eyre::Result<Zeroizing<String>>,
        out: &mut impl Write,
        rounds: u32,
    ) -> eyre::Result<()> {
        let passphrase = current_passphrase(passphrase)?;
        let _lock = lock_datadir(dir)?;
        let public_key = KeyConfig::rewrap_insecure(dir, passphrase, new_passphrase, rounds)?;
        report(dir, &public_key, out)
    }
}

/// The current passphrase, which only `--bls-passphrase-source no-passphrase` leaves out.
fn current_passphrase(passphrase: Option<Zeroizing<String>>) -> eyre::Result<Zeroizing<String>> {
    passphrase.ok_or_else(|| {
        eyre::eyre!(
            "keytool rewrap needs the current passphrase of {BLS_WRAPPED_KEYFILE}, and \
             --bls-passphrase-source no-passphrase supplies none"
        )
    })
}

/// Hold the datadir lock a node takes, so the key file is not replaced under a running node and
/// a starting node does not remove the backup of a file it did not open.
fn lock_datadir<TND: TelcoinDirs>(dir: &TND) -> eyre::Result<PidLock> {
    // without keys there is nothing to rewrap; say so before the lockfile is created
    if !KeyConfig::keys_exist(dir)? {
        return Err(eyre::eyre!(
            "no BLS keys found at {}\nhint: generate keys first with `keytool generate \
             validator|observer`",
            dir.node_keys_path().display()
        ));
    }
    PidLock::acquire(dir)
}

/// Print the rewrapped key file, its unchanged public key and the backup.
fn report<TND: TelcoinDirs>(
    dir: &TND,
    public_key: &BlsPublicKey,
    out: &mut impl Write,
) -> eyre::Result<()> {
    let keys_dir = dir.node_keys_path();
    writeln!(out, "OK  BLS key rewrapped: {}", keys_dir.join(BLS_WRAPPED_KEYFILE).display())?;
    writeln!(out, "    bls_public_key: {public_key} (unchanged)")?;
    writeln!(
        out,
        "    previous file kept as {} until the node next starts with the new passphrase",
        keys_dir.join(BLS_WRAPPED_KEYFILE_BACKUP).display()
    )?;
    Ok(())
}
