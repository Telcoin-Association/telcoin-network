# Carried patch: libp2p-quic

This directory holds a vendored copy of `libp2p-quic` with a small additive change. The root
`Cargo.toml` selects it with `[patch.crates-io]` and keeps it out of the workspace with
`exclude`, so the upstream code keeps upstream style and lints.

## Upstream

- Crate: `libp2p-quic` 0.14.0 from crates.io.
- crates.io checksum (from the base `Cargo.lock`):
  `4f78ca359466657b380e469fe8c04df2f4447d1430838e6c3cef4a1c51ccb2ee`.
- Resolved stack (the node `Cargo.lock`): libp2p 0.57.0, libp2p-tls 0.7.0, quinn 0.11.9,
  quinn-proto 0.11.19, rustls 0.23.46, AWS-LC 1.18.1 / 0.45.0 and rustls-webpki 0.103.16.
  The carried `Cargo.lock` of this crate pins the provider and quinn versions of the node:
  quinn 0.11.9, AWS-LC 1.18.1 / 0.45.0, rustls-webpki 0.103.16, libp2p-identity 0.3.0 and
  tokio 1.53.3. The own-manifest tests therefore run on the stack the node ships.
- Dependencies, features and crypto provider are the same as upstream (tokio feature, quinn
  `rustls-aws-lc-rs` and `futures-io`, ring). `Cargo.toml` is the upstream
  `Cargo.toml.orig` with registry versions in place of workspace references, so the crate
  builds outside the rust-libp2p workspace. The override changes the `source` and `checksum`
  lines of `libp2p-quic`; the maintenance qualification also updates the registry crypto
  pins to address RUSTSEC-2026-0285. The active record retains source and feature evidence.
- The upstream `tests/stream_compliance.rs` is not carried: it needs a rust-libp2p
  workspace crate that is not published at a matching version.
- The upstream `Cargo.lock` is not carried. The crate has its own `Cargo.lock` so the CI test
  can run with `--locked`; that lock is a build input, not part of the patch.

## Why the patch exists

The patch closes a private advisory. In upstream 0.14.0 the listener accepts every incoming
attempt, and quinn then creates connection state and does handshake work before the remote
shows that it can receive packets at its source address. The patch adds:

- `Config::retry_unvalidated_incoming` (default `false`, upstream behavior): the listener
  answers an attempt from an address that is not validated with a QUIC Retry
  (RFC 9000 section 8.1) before any connection state exists. The listener refuses an
  attempt that may not get a Retry, and ignores an attempt when the Retry fails.
- `Config::max_incoming`, `incoming_buffer_size`, `incoming_buffer_size_total` and
  `retry_token_lifetime` (default `None`, quinn defaults): the quinn `ServerConfig` bounds
  of the queue that holds attempts before the listener decides.
- `Config::max_incoming_outcomes_per_poll` (default 128): the number of Retry, Refuse or
  Ignore outcomes one listener poll handles. At the cap the listener wakes its task and
  yields, so a stream of attempts cannot keep the swarm task from yielding. A value below 1
  acts as 1. The cap binds only when Retry is on, because an accepted attempt returns an
  event at once.
- `IncomingStats` (shared atomic counters: retried, accepted, refused, ignored, budget
  yields) through `Config::incoming_stats`. `refused` counts both an attempt the listener
  refuses and an attempt that fails in quinn `Incoming::accept`. A stale Initial can be
  discarded without a close response; the listener still returns the upstream `ListenerError`.

The new code is in `src/incoming.rs`. `src/transport.rs` gets `Listener::poll_accept`, a
bounded `try_fold` over the accept future. The fold form (not a `loop`) keeps the diff small
and matches the house rules of the node repository.

`Config::inbound_accept_task` (default `None`) is an opt-in measurement prototype for
telcoin-network issue #1741. With `None` the listener decides on attempts and accepts them
inline, inside `Transport::poll` on the swarm task, exactly as before. With `Some(capacity)`
each listener spawns one task on the provider runtime (`Provider::spawn`) that waits for
attempts, applies the same Retry policy and per-poll outcome cap (it yields to the executor
at the cap), runs `Incoming::accept`, and queues the accepted handshakes in a bounded channel
of `capacity` entries until the swarm takes them. The bound is explicit: at most `capacity`
accepted handshakes wait for the swarm, and `max_incoming` bounds the attempts ahead of them.
The task ends when the listener closes or is dropped. The node sets the field from
`quic_config.inbound_accept_task` (`mode: inline`, or `mode: spawned` with a `capacity`).

Public tracking: telcoin-network issues #1431 (maintenance and advisory coverage of carried
transport patches) and #1432 (QUIC listener and cross-release interoperability coverage).

The patch also fixes the socket a dial leaves from. A dial reuses a listener's socket, and
upstream `GenTransport::eligible_listener` accepts any listener of the target's IP family for
a non-loopback target, including one bound to 127.0.0.1 or `::1`. Such a socket cannot send to
another host, so a node whose listeners all bind a loopback IP (keytool's default without
`--external-*-addr`) found no public peers. The patch drops, for a non-loopback target, every
listener whose bound socket address is loopback. With none left, `dial` does what upstream
does with no listener: it uses the per-family dialer socket bound to the unspecified address
(`PortUse::Reuse`) or a fresh one (`PortUse::New`), and a hole punch fails with
`Error::NoActiveListenerForDialAsListener`. Upstream rust-libp2p master still accepts such a
listener (checked 2026-11-14). `tests/smoke.rs::non_loopback_dial_skips_loopback_listener`
covers the fix, and `CHANGELOG.md` records it.

The patch also adds a TLS key exchange policy (telcoin-network #1941 and #1951).
`Config::require_post_quantum_key_exchange` (default `false`, upstream behavior) and
`Config::key_exchange_observer` (default `None`) are new fields. After every handshake,
`Connecting` reads `HandshakeData::negotiated_key_exchange_group` from the carried `quinn-proto`
patch, reports it to the observer, and logs it: the hybrid at `debug`; any other group at `debug`
for an inbound handshake and at `warn` for an outbound handshake. The inbound line runs before
peer admission, so any host that reaches the QUIC port could otherwise write `warn` lines at
will; the observer carries the production signal, and an outbound downgrade names a peer this
node chose to dial (#1951). Under the strict switch a handshake that did not
negotiate `X25519MLKEM768` is closed with the application error code `0x4b58` and the reason
`post-quantum key exchange required`, and the upgrade fails with
`Error::KeyExchangeDowngrade`. The new code is in `src/config.rs`,
`src/connection/connecting.rs`, `src/lib.rs` and `src/transport.rs`; `CHANGELOG.md` records
the change.

The patch also adds a key exchange group list (telcoin-network #1942). `Config` keeps the node
identity in a private `keypair: libp2p_identity::Keypair` field, set by `Config::new`. The
setter `Config::with_key_exchange_groups(groups)` rebuilds both TLS configurations from that
identity through the carried `libp2p-tls` list builders, so every handshake offers and accepts
only `groups`, in this order, most preferred first. The stock `Config::new` keeps the rustls
default list. The setter returns `KeyExchangeGroupsError`: `Tls` when the libp2p-tls builders
reject the list or the identity, `Quic` when quinn finds no QUIC initial cipher suite in a
rebuilt configuration. The key exchange policy of #1941 is unchanged by the setter. The new
code is in `src/config.rs`; `CHANGELOG.md` records the change.

## Diff against upstream

Issue #1680 extends `IncomingStats` with fixed stage/decision/reason outcomes and shares an
optional observer from the pinned [quinn-proto companion](../quinn-proto/PATCH.md). This exposes
token failures, actual incoming occupancy, effective ceilings and cap drops before the application
hook. Accepted upgrades carry a guard until completion, timeout or cancellation. Legacy aggregate
counters remain available. See [the observations contract](../../docs/quic-incoming-metrics.md)
for the exact meanings and queries. Root and candidate manifests select both carried sources;
independent interoperability peers retain their registry sources.

`tests/smoke.rs` calls its own `Spawn` trait as `<P as Spawn>::spawn`: the carried
`Provider::spawn` (used by `inbound_accept_task`) makes `P::spawn` ambiguous, so the upstream
file does not compile with the `tokio` feature.

`patches/libp2p-quic/Cargo.toml` carries a `[patch.crates-io]` block that points `libp2p-tls`
and `quinn-proto` at the sibling carried crates, and the crate has its own `Cargo.lock`. The
tests run from the repository root with
`cargo test --locked --manifest-path patches/libp2p-quic/Cargo.toml --features tokio`, which CI
runs in `.github/workflows/pr.yaml` and `.github/workflows/main-compiles.yaml` (step name
`Test the carried QUIC transport`).

`upstream.diff` is the unified diff against the registry copy, with relative paths and no
file times. The upstream side uses `Cargo.toml.orig` as `Cargo.toml` and leaves out the
registry files. Regenerate it from the repository root (`git diff` exits 1 when the trees
differ, which is expected):

```sh
UP=$(ls -d ~/.cargo/registry/src/index.crates.io-*/libp2p-quic-0.14.0 | head -n 1)
TMP=$(mktemp -d)
cp -R "$UP" "$TMP/upstream"
cp -R patches/libp2p-quic "$TMP/patched"
mv "$TMP/upstream/Cargo.toml.orig" "$TMP/upstream/Cargo.toml"
rm -f "$TMP/upstream/Cargo.lock" "$TMP/upstream/.cargo-ok" "$TMP/upstream/.cargo_vcs_info.json"
rm -f "$TMP/patched/PATCH.md" "$TMP/patched/upstream.diff" "$TMP/patched/Cargo.lock"
(cd "$TMP" && git diff --no-index --full-index --no-color --no-ext-diff --no-prefix upstream patched) \
  > patches/libp2p-quic/upstream.diff
rm -rf "$TMP"
```

The carried crate's own `Cargo.lock` is a build input for the `--locked` CI test, not part of
the patch; `etc/transport-patches/sources.py` drops it the same way.

## Advisory coverage

The [active maintenance record](../../docs/transport-patches/libp2p-quic/README.md)
names @MavenRain as the accepted maintenance and advisory owner, with weekly review
and review on every transport dependency update. It records upstream provenance,
submission and removal plans, crypto features and the production key logging policy.

Required transport CI runs cargo-audit 0.22.2 and cargo-deny 0.20.2 against a real
published advisory control. Both detect vulnerable registry `quinn-proto` 0.11.6
and miss the identical path source. The record documents that gap, a source-neutral
advisory match, separate Dependabot observations and the owned monitoring procedure.
The gate also audits a registry-form copy of the lockfile, so advisories against the
carried versions are still matched. `quinn-proto` is carried by path as well and has its
own record (`patches/quinn-proto/PATCH.md`); `quinn` and the TLS crates remain registry
crates; `libp2p-tls` is carried as `patches/libp2p-tls` since issue #1942 (see
`patches/libp2p-tls/PATCH.md`). Extend the same record before carrying another crate
from a different source form. Passing a scanner alone does not qualify this copy.

## Removal condition

Remove this copy and the `[patch.crates-io]` entry when upstream `libp2p-quic` exposes a
decision hook on incoming attempts (Retry, Refuse or Ignore before accept) and the quinn
queue bounds, and no longer dials a non-loopback address from a listener bound to a loopback
IP. Then set the same values through the upstream API. `Config::with_key_exchange_groups` and
`KeyExchangeGroupsError` leave with the carried `libp2p-tls` list builders once upstream ships
a list API. The enforced group constant `REQUIRED_KEY_EXCHANGE_GROUP` in
`src/connection/connecting.rs` becomes a set once rustls ships SecP384r1MLKEM1024 (0x11ED).
