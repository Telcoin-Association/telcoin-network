//! `verify` subcommand: open the BLS key with the supplied passphrase and print its public key.
//!
//! An operator runs it to check a passphrase, for example after `keytool rewrap` or before a
//! restart, without starting a node and without changing the datadir: unlike `generate pop`, it
//! never rewrites `node-info.yaml`.

use clap::Args;
use std::io::Write;
use tn_config::{KeyConfig, TelcoinDirs, BLS_KEYFILE, BLS_WRAPPED_KEYFILE};
use zeroize::Zeroizing;

/// Open the BLS key with the supplied passphrase and print its public key.
///
/// Reads the key the way `node` does and writes nothing. The command fails (exit status 1) on a
/// wrong passphrase and on a missing or unreadable key.
#[derive(Debug, Clone, Args)]
pub struct VerifyArgs;

impl VerifyArgs {
    /// Open the key in `dir` with `passphrase` and write the key file and its BLS public key to
    /// `out`.
    pub fn execute<TND: TelcoinDirs>(
        &self,
        dir: &TND,
        passphrase: Option<Zeroizing<String>>,
        out: &mut impl Write,
    ) -> eyre::Result<()> {
        let key_config = read_existing_keys(dir, passphrase)?;
        let keyfile =
            if key_config.bls_key_is_cleartext() { BLS_KEYFILE } else { BLS_WRAPPED_KEYFILE };
        // printed in the bs58 encoding node-info.yaml uses (BlsPublicKey Display)
        writeln!(out, "OK  BLS key opened: {}", dir.node_keys_path().join(keyfile).display())?;
        writeln!(out, "    bls_public_key: {}", key_config.primary_public_key())?;
        Ok(())
    }
}

/// Read the node's existing BLS keys for a keytool command that never creates them (`verify`,
/// `generate pop`), with a hint for the operator on failure.
///
/// The hint tells "no keys yet" apart from "keys present but unreadable", and names the
/// passphrase source that would open the key that is there.
pub(crate) fn read_existing_keys<TND: TelcoinDirs>(
    dir: &TND,
    passphrase: Option<Zeroizing<String>>,
) -> eyre::Result<KeyConfig> {
    let passphrase_given = passphrase.is_some();
    KeyConfig::read_config(dir, passphrase).map_err(|e| {
        let keys_dir = dir.node_keys_path();
        let shown = keys_dir.display();
        // An error checking a key file (for example a keys directory this user cannot
        // search) is not read as "absent", the same as in `read_config`, so the hint
        // agrees with the error it wraps.
        let exists = |file: &str| std::fs::exists(keys_dir.join(file));
        match (exists(BLS_WRAPPED_KEYFILE), exists(BLS_KEYFILE)) {
            (Err(_), _) | (_, Err(_)) => eyre::eyre!(
                "could not read existing BLS keys from {shown}: {e}\n\
                 hint: the key files could not be checked - verify that this user can \
                 access {shown} (its owner and permissions)"
            ),
            // a passphrase never unlocks the cleartext bls.key; name the source that does
            (Ok(false), Ok(true)) if passphrase_given => eyre::eyre!(
                "could not read existing BLS keys from {shown}: {e}\n\
                 hint: the BLS key is stored unencrypted (bls.key) - rerun with \
                 `--bls-passphrase-source no-passphrase` to use it"
            ),
            // only the encrypted bls.kw exists, and nothing was given to unlock it
            (Ok(true), Ok(false)) if !passphrase_given => eyre::eyre!(
                "could not read existing BLS keys from {shown}: {e}\n\
                 hint: the BLS key is encrypted (bls.kw) - supply its passphrase through \
                 `--bls-passphrase-source`"
            ),
            (Ok(false), Ok(false)) => eyre::eyre!(
                "no BLS keys found at {shown}: {e}\n\
                 hint: generate keys first with `keytool generate validator|observer`"
            ),
            _ => eyre::eyre!(
                "could not read existing BLS keys from {shown}: {e}\n\
                 hint: the keys exist but could not be read - verify the BLS passphrase is correct"
            ),
        }
    })
}
