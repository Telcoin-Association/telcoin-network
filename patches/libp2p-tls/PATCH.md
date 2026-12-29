# Carried patch: libp2p-tls

This directory holds a vendored copy of `libp2p-tls` with a small additive change. The root
`Cargo.toml` selects it with `[patch.crates-io]` and keeps it out of the workspace with
`exclude`, so the upstream code keeps upstream style and lints.

## Upstream

- Crate: `libp2p-tls` 0.7.0 from crates.io.
- crates.io checksum (from the base `Cargo.lock`):
  `01dc85ad2bbc3506502f430a00dd913ec87f31e1894291cb9b923168babb6485`.
- Upstream git revision: `7171dce2f90c05ba7892d4ba926abb1881db27c7`
  (`.cargo_vcs_info.json` in the registry copy under
  `~/.cargo/registry/src/*/libp2p-tls-0.7.0/`, `path_in_vcs` `transports/tls`).
- Resolved stack (the node `Cargo.lock`): rustls 0.23.46, AWS-LC 1.18.1 / 0.45.0,
  rustls-webpki 0.103.16, ring 0.17.14, rcgen 0.13.2, libp2p-core 0.44.0, libp2p-identity 0.3.0,
  x509-parser 0.18.1, yasna 0.6.0 and futures-rustls 0.26.0.
- Dependencies, features and crypto provider are the same as upstream (rustls with
  `aws-lc-rs`, `prefer-post-quantum` and `std`, ring, rcgen). `Cargo.toml` is the upstream
  `Cargo.toml.orig` with registry versions in place of workspace references, so the crate
  builds outside the rust-libp2p workspace. The `exclude = ["src/test_assets"]` line is
  upstream.
- The upstream `tests/smoke.rs` is carried unchanged: it needs only the published dev
  dependencies.
- The upstream `Cargo.lock` is not carried. The crate has its own `Cargo.lock` so the CI test
  can run with `--locked`; that lock is a build input, not part of the patch.

## Why the patch exists

Issue #1942 needs a configured key exchange group list. The stock `make_client_config` and
`make_server_config` builders hard-code the rustls default list, so a node cannot offer or
accept a chosen ordered list. The patch adds, next to the untouched stock builders:

- `make_client_config_with_kx_groups(keypair, remote_peer_id, groups)` and
  `make_server_config_with_kx_groups(keypair, groups)`, both returning `Result<_, ConfigError>`.
  The client builder offers the groups in order, most preferred first. The server builder
  accepts only the groups in the list, and the order of the client decides among them. An
  empty list or a list rustls cannot use with TLS 1.3 is `ConfigError::Builder`. The stock
  builders keep the rustls default list.
- `ConfigError`, the error type of the new builders: `Certificate` (the libp2p certificate
  could not be generated), `Builder` (rustls rejected the key exchange group list for TLS
  1.3) and `CertResolver` (rustls rejected the certificate key).
- `provider_with_kx_groups`, a private helper that builds the AWS-LC provider with
  `cipher_suites` from the libp2p verifier and `kx_groups` set to the given list.

The new code is in `src/lib.rs`, from the `/// Errors from building` doc comment to the end
of `make_server_config_with_kx_groups`. The rest of the file is unchanged except the removed
`cfg(test)` module.

Tests: the stock `#[cfg(test)]` module of `src/lib.rs` (one test,
`prefers_x25519_mlkem768`) moved to `patches/libp2p-tls/tests/kx_groups.rs` together with
five new tests: `kx_group_list_restricts_the_offered_groups`,
`two_entry_list_negotiates_the_first_entry_between_full_peers`,
`two_entry_list_falls_back_to_the_second_entry_against_an_x25519_only_peer`,
`disjoint_lists_fail_the_handshake` and `empty_list_is_a_builder_error`. The move is needed
because the crates.io package excludes `src/test_assets` (the `exclude` line in
`patches/libp2p-tls/Cargo.toml`), so the lib test target of the carried crate cannot compile.
The tests run from the repository root with
`cargo test --locked --manifest-path patches/libp2p-tls/Cargo.toml --test kx_groups --test smoke`,
and CI runs that command in `.github/workflows/pr.yaml` and
`.github/workflows/main-compiles.yaml` (step name
`Test the carried TLS key exchange group lists`). The crate has its own `Cargo.lock` for that
`--locked` run. That lock pins the provider stack of the node build in the resolved-stack
bullet above: rustls 0.23.46, rustls-webpki 0.103.16, AWS-LC 1.18.1 / 0.45.0,
libp2p-identity 0.3.0 and tokio 1.53.1. The carried tests therefore run on the stack the node
ships.

Key logging: the list builders set `key_log` to `rustls::KeyLogFile`, exactly as the stock
builders do since 0.6.3. The effective configuration of the node is therefore unchanged:
rustls writes TLS secrets to the file that an inherited `SSLKEYLOGFILE` names, and writes
nothing when the variable is unset. This carry makes no production key-logging decision. To
drop `KeyLogFile` from the list builders is a separate decision, and no check in this carry
proves that `SSLKEYLOGFILE` is unset on a node.

Upstream PR libp2p/rust-libp2p#6854 adds a boolean `require_post_quantum` instead of a list.
The carried builders are the list-shaped superset, and the patch goes away once upstream
ships a list API.

## Diff against upstream

`upstream.diff` next to this file is the unified diff against the registry copy, with relative
paths and no file times. The upstream side uses `Cargo.toml.orig` as `Cargo.toml` and leaves
out the registry files. `CHANGELOG.md` and `tests/kx_groups.rs` are on the patched side of the
diff. Regenerate it from the repository root (`git diff` exits 1 when the trees differ, which
is expected):

```sh
UP=$(ls -d ~/.cargo/registry/src/index.crates.io-*/libp2p-tls-0.7.0 | head -n 1)
TMP=$(mktemp -d)
cp -R "$UP" "$TMP/upstream"
cp -R patches/libp2p-tls "$TMP/patched"
mv "$TMP/upstream/Cargo.toml.orig" "$TMP/upstream/Cargo.toml"
rm -f "$TMP/upstream/Cargo.lock" "$TMP/upstream/.cargo-ok" "$TMP/upstream/.cargo_vcs_info.json"
rm -f "$TMP/patched/PATCH.md" "$TMP/patched/upstream.diff" "$TMP/patched/Cargo.lock"
(cd "$TMP" && git diff --no-index --full-index --no-color --no-ext-diff --no-prefix upstream patched) \
  > patches/libp2p-tls/upstream.diff
rm -rf "$TMP"
```

The carried crate's own `Cargo.lock` is a build input for the `--locked` CI test, not part of
the patch; `etc/transport-patches/sources.py` drops it the same way. That script reproduces
this diff in CI from the checksum-identified registry archive.

## Advisory coverage

The [libp2p-tls-6634 record](../../docs/transport-patches/libp2p-tls-6634/README.md) is the
transcript candidate record for upstream PR #6634; it does not qualify this carry.

Required transport CI runs cargo-audit 0.22.2 and cargo-deny 0.20.2 against a real published
advisory control. Both miss an identical path source
(`docs/transport-patches/libp2p-quic/README.md`), so a plain audit of the node lockfile
does not match advisories against this path crate. The gate closes that gap as it does for
the `libp2p-quic` carry: `etc/transport-patches/advisories.py` audits a registry-form copy of
the node lockfile in which every path package of the transport closure carries the registry
source. That closure (`transport_closure` in `etc/transport-patches/sources.py`) starts at
`libp2p-tls`, so cargo-audit matches advisories against `libp2p-tls` 0.7.0 by name and
version. Passing a scanner alone does not qualify this copy; the `transport-patches.yaml`
workflow remains the gate.

## Removal condition

Remove this copy and the `[patch.crates-io]` entry when upstream `libp2p-tls` ships a
list-shaped key exchange group API (a later release than #6854, which only adds a boolean)
that replaces `make_client_config_with_kx_groups`,
`make_server_config_with_kx_groups` and `ConfigError`. Then set the same key exchange group
list through the upstream API. The workspace `[patch.crates-io]` entry and the `exclude` line
in the root `Cargo.toml`, the `"libp2p-tls": "0.7.0"` entry in
`etc/transport-patches/sources.py`, the `Test the carried TLS key exchange group lists` step
in `.github/workflows/pr.yaml` and `.github/workflows/main-compiles.yaml`, and this directory
(with its `Cargo.lock` and `tests/kx_groups.rs`) are what is removed.
