.PHONY: help attest udeps check test test-cargo test-faucet coverage coverage-html fmt clippy clippy-fix docker-login docker-adiri docker-devnet docker-worker-gateway docker-node-record-api docker-push docker-builder docker-builder-init up down validators pr init-submodules update-tn-contracts revert-submodule clean-logs book book-serve release-prep release-tag release-build release-sign release-verify release-publish release-lint yubikey-setup

# full path for the Makefile
ROOT_DIR:=$(shell dirname $(realpath $(firstword $(MAKEFILE_LIST))))
BASE_DIR:=$(shell basename $(ROOT_DIR))

# nightly toolchain used for fmt/clippy/udeps (rustfmt and clippy use nightly-only options)
NIGHTLY:=$(shell cat $(ROOT_DIR)/rust-nightly)

.DEFAULT: help

# Image repository of the ad-hoc images that docker-adiri, docker-devnet, docker-worker-gateway,
# docker-node-record-api and docker-push build or push. Release images have their own
# packages, and only etc/release.sh writes them (release-build pushes the tag, release-publish
# moves the alias): the node's are ghcr.io/telcoin-association/tn-mainnet for mainnet tags and
# ghcr.io/telcoin-association/tn-testnet for adiri tags; the edge services' are
# ghcr.io/telcoin-association/tn-worker-gateway and ghcr.io/telcoin-association/tn-node-record-api,
# each shared by mainnet and adiri tags.
GHCR_IMAGE := ghcr.io/telcoin-association/tn-dev

# Ad-hoc images are always $(GHCR_IMAGE):dev-<flavor>-$(TAG), so TAG defaults to the
# 12-character commit. The release-* targets take TAG as a release tag
# (vX.Y.Z[-adiri][-rcN]); see docs/src/maintainers/releasing.md.
TAG ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)

# Linter images for release-lint, pinned by digest.
ACTIONLINT_IMAGE := rhysd/actionlint:1.7.12@sha256:b1934ee5f1c509618f2508e6eb47ee0d3520686341fec936f3b79331f9315667
SHELLCHECK_IMAGE := koalaman/shellcheck-alpine:v0.11.0@sha256:9955be09ea7f0dbf7ae942ac1f2094355bb30d96fffba0ec09f5432207544002
BASH32_IMAGE := bash:3.2@sha256:2556c2da19c32c1614d318645c73a7bf64d38be21cf69e98e3ca51f053983719

# git commit embedded in the image version string (vergen override; avoids needing .git in
# the build context). Falls back to `unknown` outside a git checkout.
GIT_SHA := $(shell git rev-parse HEAD 2>/dev/null || echo unknown)

help:
	@echo ;
	@echo "=== Prerequisites ===" ;
	@echo "  cargo install cargo-nextest --locked   # fast test runner" ;
	@echo "  cargo install cargo-llvm-cov           # code coverage" ;
	@echo "  cargo install sccache --locked         # compilation cache (optional)" ;
	@echo "  cargo install mdbook --version 0.5.4 --locked   # docs site builder" ;
	@echo ;
	@echo "make attest" ;
	@echo "    :::> Run CI locally and submit signed attestation to Adiri testnet." ;
	@echo ;
	@echo "make udeps" ;
	@echo "    :::> Check unused dependencies in the entire project by package." ;
	@echo "    :::> Dev needs 'cargo-udeps' installed." ;
	@echo "    :::> Dev also needs the rust nightly pinned in rust-nightly and protobuf (on mac). ";
	@echo "    :::> To install run: 'cargo install cargo-udeps --locked'." ;
	@echo ;
	@echo "make check" ;
	@echo "    :::> Cargo check workspace with all features activated." ;
	@echo ;
	@echo "make test" ;
	@echo "    :::> Run all tests in workspace using cargo-nextest (faster parallel execution)." ;
	@echo ;
	@echo "make test-cargo" ;
	@echo "    :::> Run all tests using cargo test (fallback if nextest not installed)." ;
	@echo ;
	@echo "make test-faucet" ;
	@echo "    :::> Run the faucet e2e test (e2e-tests built with its faucet feature)." ;
	@echo ;
	@echo "make test-restarts" ;
	@echo "    :::> Test restart integration tests." ;
	@echo ;
	@echo "make test-e2e-forked" ;
	@echo "    :::> Run the e2e suite with the seed-signature, PREVRANDAO, leader-seeded-ordering and sub-second-timestamp forks armed from genesis." ;
	@echo ;
	@echo "make test-e2e-governance-safe" ;
	@echo "    :::> Build the adiri e2e node binary and run the governance-Safe fork across a live boundary." ;
	@echo "    :::> The only lane where TN_GOVERNANCE_SAFE_FORK_EPOCH is not inert." ;
	@echo ;
	@echo "make test-e2e-reth-migration" ;
	@echo "    :::> Build the default (tn-lmdb) and MDBX e2e node binaries; start a committee on MDBX and restart each validator on tn-lmdb." ;
	@echo "    :::> Each must migrate its reth database and follow the chain. TN_BIN_PATH_PREV = MDBX binary, TN_BIN_PATH = default binary." ;
	@echo ;
	@echo "make test-e2e-resync" ;
	@echo "    :::> Build the default (tn-lmdb) and MDBX e2e binaries; upgrade a validator of a TN_RESYNC_BIN_PREV committee in place, run db reset-execution" ;
	@echo "    :::> on it, and require it to rebuild from genesis and match a validator still on PREV. TN_RESYNC_BIN_PREV defaults to the MDBX binary." ;
	@echo ;
	@echo "make build-e2e-bin-prev" ;
	@echo "    :::> Build the e2e node binary at TN_PREV_REF (default ba7654d8a) for the mixed-binary (rolling upgrade) e2e tests." ;
	@echo "    :::> Export the path it prints as TN_BIN_PATH_PREV; the tests that need it skip without it." ;
	@echo ;
	@echo "make test-upgrade" ;
	@echo "    :::> Run the rolling upgrade test: four validators upgraded in place from TN_BIN_PATH_PREV to this tree's binary." ;
	@echo "    :::> TN_BIN_PATH_PREV defaults to the binary build-e2e-bin-prev leaves behind; run that first or export another path." ;
	@echo "    :::> To check an upgrade, build the release the network runs: make build-e2e-bin-prev TN_PREV_REF=<release>. The default ref is not a release." ;
	@echo ;
	@echo "make coverage" ;
	@echo "    :::> Run tests with coverage using cargo-llvm-cov + nextest." ;
	@echo "    :::> Requires: cargo install cargo-llvm-cov" ;
	@echo ;
	@echo "make coverage-html" ;
	@echo "    :::> Generate HTML coverage report in target/llvm-cov/html/." ;
	@echo ;
	@echo "make fmt" ;
	@echo "    :::> cargo fmt (nightly toolchain pinned in rust-nightly)" ;
	@echo ;
	@echo "make clippy" ;
	@echo "    :::> The CI clippy lane (./etc/ci-lanes.sh clippy): the release graph, all features, and all features but mdbx (nightly toolchain pinned in rust-nightly)." ;
	@echo "make clippy-fix" ;
	@echo "    :::> cargo clippy --fix over all features, then over the default features (the tn-lmdb arms)." ;
	@echo ;
	@echo "make docker-login" ;
	@echo "    :::> Log docker in to ghcr.io as your GitHub user; at docker's password prompt, paste a classic PAT with write:packages only." ;
	@echo ;
	@echo "make docker-adiri" ;
	@echo "    :::> Build a multi-arch adiri image and push it to ghcr.io/telcoin-association/tn-dev as dev-adiri-<TAG> (TAG defaults to the short commit)." ;
	@echo ;
	@echo "make docker-devnet" ;
	@echo "    :::> Build a multi-arch devnet (faucet) image and push it to ghcr.io/telcoin-association/tn-dev as dev-devnet-<TAG>." ;
	@echo ;
	@echo "make docker-worker-gateway" ;
	@echo "    :::> Build a multi-arch worker-gateway image and push it to ghcr.io/telcoin-association/tn-dev as dev-worker-gateway-<TAG>." ;
	@echo ;
	@echo "make docker-node-record-api" ;
	@echo "    :::> Build a multi-arch node-record-api image and push it to ghcr.io/telcoin-association/tn-dev as dev-node-record-api-<TAG>." ;
	@echo "    :::> Needs the tn-contracts submodule: run make init-submodules first." ;
	@echo ;
	@echo "make docker-push" ;
	@echo "    :::> Push the local dev-adiri-<TAG> image to ghcr.io/telcoin-association/tn-dev." ;
	@echo ;
	@echo "make docker-builder" ;
	@echo "    :::> Create docker builder for building telcoin-network binary container images." ;
	@echo ;
	@echo "make docker-builder-init" ;
	@echo "    :::> Bootstrap the docker builder for building telcoin-network binary container images." ;
	@echo ;
	@echo "make up" ;
	@echo "    :::> Launch the docker compose testnet in detached state: 4 local validators, each behind a worker gateway on host ports 8545-8542, and an observer (see etc/README.md)." ;
	@echo ;
	@echo "make down" ;
	@echo "    :::> Bring the docker compose containers down and remove orphans and volumes." ;
	@echo ;
	@echo "make validators" ;
	@echo "    :::> Run 4 validators locally (outside of docker)." ;
	@echo ;
	@echo "make clean-logs LOG_FILE=path/to/file.log" ;
	@echo "    :::> Strip ANSI color codes and timestamps from a log file." ;
	@echo ;
	@echo "make book" ;
	@echo "    :::> Build the docs book and open it in the default browser." ;
	@echo ;
	@echo "make book-serve" ;
	@echo "    :::> Serve the docs book at localhost:3000 with live reload." ;
	@echo ;
	@echo "make release-prep TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Prepare the release PR: set the workspace version, refresh Cargo.lock, add the CHANGELOG section." ;
	@echo ;
	@echo "make release-tag TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Create and push the GPG-signed release tag on the origin/main tip." ;
	@echo ;
	@echo "make release-build TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Build the linux/amd64 image and tarball of every binary the tag ships (node, worker-gateway, node-record-api; etc/release-components at the tag lists them)," ;
	@echo "    :::> push the node image to tn-mainnet or tn-testnet by the tag's network and the others to tn-worker-gateway and tn-node-record-api, and upload the assets to the draft release." ;
	@echo ;
	@echo "make release-sign TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Add this maintainer's GPG signatures over SHA256SUMS and, when the tag ships the edge services, SHA256SUMS-edge to the draft release." ;
	@echo ;
	@echo "make release-verify TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Verify the tag, assets, signatures and image digests of a release." ;
	@echo ;
	@echo "make release-publish TAG=vX.Y.Z[-adiri][-rcN]" ;
	@echo "    :::> Verify, then publish the draft release and move the latest or adiri alias of every image." ;
	@echo ;
	@echo "make release-lint" ;
	@echo "    :::> Run actionlint and shellcheck (pinned Docker images) on the release workflow and scripts, and check etc/release.sh against bash 3.2." ;
	@echo ;
	@echo "make yubikey-setup" ;
	@echo "    :::> One-time maintainer setup: provision the release signing key on a YubiKey (yubikey-setup.sh run in the release submodule)." ;
	@echo "    :::> A new key is a pull request to tn-release-signing, then a release submodule pointer move here. Runbook: docs/src/maintainers/yubikey-setup.md." ;
	@echo ;

# run CI locally and submit attestation githash to on-chain program
attest:
	./etc/test-and-attest.sh ;

# Run transport qualification on the attest box with explicit hardware evidence.
.PHONY: quic-attest
quic-attest:
	@test -n "$(QUIC_EVIDENCE_DIR)" -a -n "$(QUIC_QUALIFICATION_REPORT)" || { echo "Set QUIC_EVIDENCE_DIR and QUIC_QUALIFICATION_REPORT"; exit 1; }
	python3 -I testing/quic-interop/attest.py --output "$(QUIC_EVIDENCE_DIR)" --qualification "$(QUIC_QUALIFICATION_REPORT)"

# check for unused dependencies
udeps:
	find . -type f -name Cargo.toml -exec sed -rne 's/^name = "(.*)"/\1/p' {} + | xargs -I {} sh -c "echo '\n\n{}:' && cargo +$(NIGHTLY) udeps --package {}" ;

# --all-features builds the reth database on MDBX (tn-reth's opt-in `mdbx`), so the default
# features check the default backend's (tn-lmdb's) test code too.
check:
	cargo check --workspace --all-features --all-targets ;
	cargo check --workspace --all-targets ;

# run workspace unit tests (using nextest for faster parallel execution)
test:
	cargo nextest run --workspace --no-fail-fast ;

# run workspace unit tests with cargo test (fallback if nextest not installed)
# NOTE: tests that pin fork epochs through TN_*_FORK_EPOCH (proposer, voter, sub-DAG clamp,
# payload and engine tests) rely on nextest's one-process-per-test model; the overrides are
# latched once per process, so under a single-process `cargo test` those tests fail loudly.
# The worker gateway's throttled-warning log tests rely on the same model (their throttles
# are process-wide statics) and skip themselves with a message outside it.
# The CLI's `hardening_disables_core_dumps` marks its own process non-dumpable with a core
# limit of 0; it passes under `cargo test`, but leaves the rest of its test binary that way.
test-cargo:
	cargo test --workspace --no-fail-fast -- --show-output ;

# run the faucet e2e test; `crates/e2e-tests/tests/it/faucet.rs` compiles only with the e2e-tests
# `faucet` feature
test-faucet:
	cargo nextest run --package e2e-tests --features faucet --test it faucet:: ;

# Build the node binary once so e2e test processes reuse it via TN_BIN_PATH instead of
# rebuilding it through escargot (~3-10s of cargo overhead per test process). Built under the
# optimized `e2e` profile (opt-level 2 with debug-assertions/overflow-checks kept on; see
# `[profile.e2e]` in .cargo/config.toml) so the reused binary runs consensus and EVM at speed.
# Target root for the e2e node-binary build and its consumers, honoring a developer's
# CARGO_TARGET_DIR: the variable's value when set, cargo's default $(CURDIR)/target
# otherwise. A relative value is anchored at $(CURDIR) so E2E_BIN stays absolute (nextest
# runs each test from the package directory); the absolute test is $(filter /%,...) with
# plain concatenation, not $(abspath), because make functions split on whitespace and
# $(abspath) would corrupt a path containing spaces. The root is passed to the build as an
# explicit --target-dir and reused for E2E_BIN, so the producing and the consuming path
# come from one expression and cannot diverge through any other target-dir channel
# (CARGO_BUILD_TARGET_DIR or a config.toml build.target-dir keep their pre-change behavior:
# overridden by the flag).
E2E_TARGET_ROOT := $(if $(CARGO_TARGET_DIR),$(if $(filter /%,$(CARGO_TARGET_DIR)),$(CARGO_TARGET_DIR),$(CURDIR)/$(CARGO_TARGET_DIR)),$(CURDIR)/target)

# The e2e builds name no package (-p): at the virtual root cargo builds the bin with every
# member's features unified, so the e2e-tests crate's `tn-reth/test-utils` reaches this node
# binary too. The e2e lanes and the attested run therefore run a test-utils node, unlike the
# release image, which builds `-p telcoin-network` (etc/Dockerfile).
.PHONY: build-e2e-bin
build-e2e-bin:
	cargo build --profile e2e --bin telcoin-network --features tn-storage/test-utils --target-dir "$(E2E_TARGET_ROOT)" ;

# Location of the binary built by build-e2e-bin, passed to the e2e tests via TN_BIN_PATH.
# A named cargo profile emits into target/<profile>/, so the `e2e` profile binary lands here.
E2E_BIN := $(E2E_TARGET_ROOT)/e2e/telcoin-network

# Target root for the ADIRI e2e node binary. Derived from E2E_TARGET_ROOT so a developer's
# CARGO_TARGET_DIR is honored identically, and NESTED inside it rather than placed beside it so
# the directory inherits the existing `target/` ignore rule and `cargo clean` sweeps both. It has
# to be a separate root: the adiri build enables a different feature set across the whole graph,
# so sharing E2E_TARGET_ROOT would make every switch between lanes rebuild everything and would
# leave `target/e2e/telcoin-network` holding whichever feature set ran last — with no way for a
# lane consuming TN_BIN_PATH to tell.
E2E_TARGET_ROOT_ADIRI := $(E2E_TARGET_ROOT)/adiri-e2e

# Build the node binary WITH `adiri`, the only build that carries the governance-Safe fork (see
# test-e2e-governance-safe below). `tn-storage/test-utils` is a dependency-feature spec and
# `adiri` is the selected bin package's own feature; both resolve on one --features list.
.PHONY: build-e2e-bin-adiri
build-e2e-bin-adiri:
	cargo build --profile e2e --bin telcoin-network --features tn-storage/test-utils,adiri --target-dir "$(E2E_TARGET_ROOT_ADIRI)" ;

# Location of the binary built by build-e2e-bin-adiri. Same expression pairing as E2E_BIN above,
# so the producing and the consuming path cannot diverge.
E2E_BIN_ADIRI := $(E2E_TARGET_ROOT_ADIRI)/e2e/telcoin-network

# Target root for the MDBX e2e node binary: the one whose reth execution database runs on MDBX,
# the legacy backend, instead of the default tn-lmdb. Nested in E2E_TARGET_ROOT, and separate from
# it, for the same reasons as E2E_TARGET_ROOT_ADIRI: `mdbx` changes tn-reth and everything built on
# it, so a shared root would rebuild on every switch between lanes and leave
# `target/e2e/telcoin-network` running whichever backend built last, with no way for a lane
# consuming TN_BIN_PATH to tell.
E2E_TARGET_ROOT_MDBX := $(E2E_TARGET_ROOT)/mdbx-e2e

# Build the node binary WITH `mdbx`: the previous binary of the migration and resync lanes below
# (what a testnet node runs before it upgrades). Like build-e2e-bin it builds without `adiri`, so
# the fork variables below mean on those lanes what they mean on test-restarts, test-epochs and
# test-sigkill.
.PHONY: build-e2e-bin-mdbx
build-e2e-bin-mdbx:
	cargo build --profile e2e --bin telcoin-network --features tn-storage/test-utils,telcoin-network/mdbx --target-dir "$(E2E_TARGET_ROOT_MDBX)" ;

# Location of the binary built by build-e2e-bin-mdbx. Same expression pairing as E2E_BIN above,
# so the producing and the consuming path cannot diverge.
E2E_BIN_MDBX := $(E2E_TARGET_ROOT_MDBX)/e2e/telcoin-network

# The commit the mixed-binary (rolling upgrade) e2e tests run as the PREVIOUS node version: the old
# half of an in-place upgrade, or a validator still on the old binary when the rest of the network
# has moved on. Defaults to ba7654d8a, the main commit #1453 was merged onto, so the old binary is
# the last one built without the sub-second timestamp change. Any commit-ish works; the release
# this one upgrades from is
#   make build-e2e-bin-prev TN_PREV_REF=v0.17.0-adiri
# which peers with this tree. Adiri itself upgrades from it all at once, not one validator at a
# time (crates/tn-reth/README.md, "Upgrading a testnet node").
TN_PREV_REF ?= ba7654d8a

# Source checkout and target root for the previous binary. Both are NESTED in E2E_TARGET_ROOT, like
# E2E_TARGET_ROOT_ADIRI, so a developer's CARGO_TARGET_DIR is honored the same way and the
# `target/` ignore rule covers them. The sources are a detached git worktree rather than a fresh
# clone or a checkout of this tree: it shares this clone's objects (nothing to fetch), leaves this
# checkout's branch and files alone, and builds the ref with its own Makefile, Cargo.lock and
# .cargo/config.toml, so the binary is what that ref builds and not old sources under new build
# settings. The target root is separate for the same reason the adiri one is: a shared root would
# rebuild the whole graph on every switch and leave target/e2e/telcoin-network holding whichever
# sources built last.
E2E_PREV_SRC := $(E2E_TARGET_ROOT)/prev-src
E2E_TARGET_ROOT_PREV := $(E2E_TARGET_ROOT)/prev-e2e

# Location of the binary built by build-e2e-bin-prev, passed to the mixed-binary e2e tests via
# TN_BIN_PATH_PREV. The old ref's Makefile derives its --target-dir from CARGO_TARGET_DIR, which
# the build sets to E2E_TARGET_ROOT_PREV, so this is the same expression pairing as E2E_BIN.
E2E_BIN_PREV := $(E2E_TARGET_ROOT_PREV)/e2e/telcoin-network

# Build the node binary at TN_PREV_REF with that ref's own `make build-e2e-bin`. The script adds the
# worktree or checks the ref out in it, initializes tn-contracts with --reference to this
# checkout's copy (the contract history comes from local objects instead of a second download),
# builds, and fails unless the binary's --version names the ref's commit. The steps and their edge
# cases are described in etc/build-prev-e2e-bin.sh.
#
# The worktree is registered with this clone, so `git worktree list` shows it. Remove it with
#   git worktree remove --force target/prev-src
# (--force because it holds an initialized submodule). `cargo clean` deletes the directory but not
# the registration, which `git worktree list` then marks prunable: `git worktree prune` clears it,
# and the next build-e2e-bin-prev replaces it rather than registering the path a second time.
.PHONY: build-e2e-bin-prev
build-e2e-bin-prev:
	./etc/build-prev-e2e-bin.sh "$(TN_PREV_REF)" "$(E2E_PREV_SRC)" "$(E2E_TARGET_ROOT_PREV)" "$(E2E_BIN_PREV)" ;

# Seed-signature fork epoch for the e2e lanes (#1032). Defaults to u32::MAX so the default
# lanes run the fork DORMANT (wire-identical to pre-fork mainnet); non-adiri builds are
# otherwise active from genesis. Override for a fork-active lane:
#   TN_SEED_SIGNATURE_FORK_EPOCH=0 make test-e2e
# Only test-utils builds consult it (tn_types::forks::seed_signature_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# seed_signature_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_SEED_SIGNATURE_FORK_EPOCH ?= 4294967295

# Multi-workers fork epoch for the e2e lanes (issue #554). Same shape as the
# seed-signature variable above and armed independently of it: defaults to u32::MAX so the
# default lanes run the fork DORMANT (the legacy single-worker committee layout, which adiri
# writes for every epoch below its compiled MULTI_WORKERS_FORK_EPOCH of 570); without the
# override, non-adiri builds are active from genesis. Override for a fork-active lane:
#   TN_MULTI_WORKERS_FORK_EPOCH=1 make test-epochs
# Only test-utils builds consult it (tn_types::forks::multi_workers_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# multi_workers_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_MULTI_WORKERS_FORK_EPOCH ?= 4294967295

# PREVRANDAO fork epoch for the e2e lanes (#1247). Same shape as the two variables above.
# Defaults to u32::MAX so the default lanes run the fork DORMANT (the legacy
# `output_digest ^ batch_digest` mix hash, which adiri executes for every epoch below its
# compiled PREVRANDAO_FORK_EPOCH of 574); without the override, non-adiri builds are active
# from genesis. NOT independent of the seed-signature variable in the
# arming direction: `prevrandao_seed_active` requires `seed_signature_active`, so a lane needs
# BOTH armed to reach the seeded derivation. That invocation is the `test-e2e-forked` target
# below, which is what keeps the seeded arm from having zero process-level coverage.
# Pinning it here is also what keeps a `TN_SEED_SIGNATURE_FORK_EPOCH=0` lane from silently
# arming PREVRANDAO as a side effect on a non-adiri build.
# Only test-utils builds consult it (tn_types::forks::prevrandao_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# prevrandao_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_PREVRANDAO_FORK_EPOCH ?= 4294967295

# Leader-seeded-ordering fork epoch for the e2e lanes (#1260). Defaults to 0, not u32::MAX:
# non-adiri builds are active from genesis for this fork, and its gate
# (tn_types::forks::leader_seeded_ordering_active) conjoins the seed-signature fork
# fail-closed, so with TN_SEED_SIGNATURE_FORK_EPOCH left dormant the seeded ordering stays
# off regardless of this value. 0 means "the fork point itself never blocks; the seed fork
# governs", matching mainnet. Override for a boundary-crossing lane:
#   TN_SEED_SIGNATURE_FORK_EPOCH=0 TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=1 make test-epochs
# Only test-utils builds consult it (tn_types::forks::leader_seeded_ordering_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# leader_seeded_ordering_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_LEADER_SEEDED_ORDERING_FORK_EPOCH ?= 0

# Sub-second-timestamp fork epoch for the e2e lanes. Defaults to 0 for the same reason as the
# leader-seeded-ordering variable above: non-adiri builds are active from genesis for this fork,
# and its gate (tn_types::forks::subsecond_timestamp_active) conjoins the seed-signature fork
# fail-closed, so with TN_SEED_SIGNATURE_FORK_EPOCH left dormant every lane keeps the
# seconds-only header layout and timestamp rules regardless of this value. test-e2e-forked (seed
# fork 0) is the lane that runs millisecond timestamps. Override for a boundary-crossing lane:
#   TN_SEED_SIGNATURE_FORK_EPOCH=0 TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=1 make test-epochs
# Only test-utils builds consult it (tn_types::forks::subsecond_timestamp_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# subsecond_timestamp_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_SUBSECOND_TIMESTAMP_FORK_EPOCH ?= 0

# Leader-schedule-window fork epoch (#472) for the e2e lanes. Defaults to u32::MAX, the 60-slot
# reputation window, matching the e2e harness default (TestBinary::command): the mixed-binary
# lanes run a previous binary that predates the gate and always uses 60 slots, and nodes on
# different windows compute different sub-DAG digests. test-e2e-forked arms it with 0, the 61-slot
# window a non-adiri build uses from genesis. Lanes that do not pass it get the harness default.
# Only test-utils builds consult it (tn_types::forks::leader_schedule_window_fork_epoch_override).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# leader_schedule_window_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_LEADER_SCHEDULE_WINDOW_FORK_EPOCH ?= 4294967295

# Governance-Safe fork epoch for the e2e lanes. Defaults to u32::MAX so every lane below runs
# the fork DORMANT (the pre-fork Safe state, which live adiri keeps until its compiled
# GOVERNANCE_SAFE_FORK_EPOCH of 554 fires in the block closing epoch 553). UNLIKE the five
# variables above it cannot arm the fork on those lanes at all: the entire mechanism —
# governance_safe_fork_epoch, apply_governance_safe_fork, and the boundary trigger in tn-reth's
# `finish` — is #[cfg(feature = "adiri")], with no unconditional entry point, and
# `build-e2e-bin` builds the node binary WITHOUT `adiri`. On the
# test-restarts/test-epochs/test-e2e/test-e2e-forked binaries the fork is therefore compiled
# out and this variable only decorates the child's startup log.
# The one invocation that arms it is `make test-e2e-governance-safe` below, which runs the adiri
# e2e binary and supplies its own TN_E2E_GOVERNANCE_SAFE_FORK_EPOCH. Arming this variable on a
# lane below is now a named test failure rather than a silent no-op — see
# crates/e2e-tests/tests/it/governance_safe_fork.rs.
# BOTH test-utils and adiri are required to consult it
# (tn_types::forks::governance_safe_fork_epoch_override, reached only through the adiri-only
# governance_safe_fork_epoch).
# Set only on name-filtered nextest lines, never a bare --workspace run: tn-types'
# governance_safe_override_is_inert_when_unset requires a process WITHOUT the variable.
TN_GOVERNANCE_SAFE_FORK_EPOCH ?= 4294967295

# The fork epoch `test-e2e-governance-safe` ARMS, on the adiri binary that can execute it. 2 puts
# the boundary in the epoch-closing block that concludes epoch 1, so the lane observes genesis
# (pre-fork) and the tip (post-fork) inside a short run. Deliberately a SECOND variable rather
# than an override of the one above: that keeps a default lane from arming the fork through this
# value and keeps a `TN_GOVERNANCE_SAFE_FORK_EPOCH=...` on the command line from disarming this
# lane. The test rejects 0 (the `concluding epoch + 1 ==` trigger can never match it) and refuses
# a value large enough to outrun the test budget.
TN_E2E_GOVERNANCE_SAFE_FORK_EPOCH ?= 2

# run restart integration tests
test-restarts: build-e2e-bin
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run --run-ignored all test_restarts ;

.PHONY: test-sigkill
# Reproduce abrupt validator restarts across a measured epoch boundary, with retained capture.
SIGKILL_FILTER ?= test(sigkill::)
test-sigkill: build-e2e-bin
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run --profile sigkill --locked -p e2e-tests --test it --run-ignored all -E '$(SIGKILL_FILTER)' ;

# run epoch integration tests (same filter as the public-tests epoch line). The scheduled
# Durable e2e lane (#1149) runs this and test-restarts nightly; the spawned nodes' tndb
# consensus DB syncs for real at every durability barrier.
test-epochs: build-e2e-bin
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all test_epoch ;

# The previous binary test-upgrade runs: an exported TN_BIN_PATH_PREV wins, otherwise the one
# build-e2e-bin-prev leaves at E2E_BIN_PREV.
TN_BIN_PATH_PREV ?= $(E2E_BIN_PREV)

# run the mixed-binary (rolling upgrade) test: four validators start on TN_BIN_PATH_PREV and are
# upgraded in place, one at a time, to this tree's binary (tests/it/upgrade.rs). Both binaries get
# the same fork pins. The previous binary is not built here, because which ref to compare against
# is the caller's choice; without one the target stops rather than letting the test skip. Before an
# upgrade, compare against the release the network runs (make build-e2e-bin-prev
# TN_PREV_REF=<release>): TN_PREV_REF's default is the commit the sub-second timestamp tests need.
.PHONY: test-upgrade
test-upgrade: build-e2e-bin
	@test -x "$(TN_BIN_PATH_PREV)" || { echo "no previous node binary at $(TN_BIN_PATH_PREV): run make build-e2e-bin-prev TN_PREV_REF=<release> or export TN_BIN_PATH_PREV" ; exit 1 ; }
	TN_BIN_PATH="$(E2E_BIN)" TN_BIN_PATH_PREV="$(TN_BIN_PATH_PREV)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all test_upgrade ;

# run e2e tests
test-e2e: build-e2e-bin
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) TN_LEADER_SCHEDULE_WINDOW_FORK_EPOCH=$(TN_LEADER_SCHEDULE_WINDOW_FORK_EPOCH) cargo nextest run -p e2e-tests --run-ignored ignored-only --all-features ;

# run the e2e tests with the PREVRANDAO fork ARMED, the only invocation that executes the
# seeded mix hash on spawned nodes. Both variables are required and neither is redundant:
# `prevrandao_seed_active` is their conjunction, so arming PREVRANDAO alone leaves the legacy
# XOR in force. This lane is the post-fork wire format's only process-level coverage: every
# other lane keeps the u32::MAX default, which on the adiri lane also overrides the compiled
# PREVRANDAO_FORK_EPOCH of 574. A script still using the older one-variable
# `TN_SEED_SIGNATURE_FORK_EPOCH=0 make test-e2e` form now exercises the legacy arm.
# Arming the seed fork here also arms leader-seeded ordering (#1260) and sub-second
# timestamps, whose fork points default to 0 and whose gates conjoin the seed fork: this lane
# runs the seed-signature, PREVRANDAO, leader-seeded-ordering and sub-second-timestamp forks
# together, as a non-adiri build does from genesis (the multi-workers fork stays on its
# u32::MAX default). It also arms the leader-schedule-window fork (#472), which is independent of
# the seed fork, so the lane runs the 61-slot reputation window a non-adiri build uses. Pass
# TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=4294967295 TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=4294967295
# TN_LEADER_SCHEDULE_WINDOW_FORK_EPOCH=4294967295 to isolate the PREVRANDAO change instead.
# Recursive rather than a second nextest line so the lane cannot drift from `test-e2e`;
# command-line assignments override the `?=` defaults above.
test-e2e-forked:
	$(MAKE) test-e2e TN_SEED_SIGNATURE_FORK_EPOCH=0 TN_PREVRANDAO_FORK_EPOCH=0 TN_LEADER_SCHEDULE_WINDOW_FORK_EPOCH=0 ;

# run the governance-Safe fork e2e test with the fork ARMED on spawned node processes. The only
# invocation that executes this fork outside the in-process adiri unit suites, and the reason
# TN_GOVERNANCE_SAFE_FORK_EPOCH is not simply inert: every lane above builds without `adiri`,
# which compiles the whole mechanism out.
#
# Not recursive through test-e2e (the way test-e2e-forked is) because it consumes a different
# binary: TN_BIN_PATH comes from E2E_BIN_ADIRI, built by the dependency above into its own
# target root.
#
# TN_E2E_ADIRI_BIN=1 is the marker the test reads to tell this lane from a default one.
# `make test-e2e` selects every #[ignore] test in the package (`--run-ignored ignored-only`),
# including this one, while TN_BIN_PATH points at the non-adiri binary; an `e2e-tests` cargo
# feature would not help, because that lane also passes `--all-features`. Without the marker the
# test skips with a warning naming this target; with it, every pre- and post-fork assertion is
# hard, so a marked run whose fork state is missing FAILS. Arming TN_GOVERNANCE_SAFE_FORK_EPOCH
# without the marker is a hard failure too, which is what stops the (previously advertised, and
# false) `TN_GOVERNANCE_SAFE_FORK_EPOCH=2 make test-e2e` form from looking like it did something.
#
# All five sibling fork variables are pinned explicitly rather than left to the build: an adiri
# build compiles DIFFERENT fork epochs for every one of them than a default build, which has
# all five active from genesis (adiri: seed-signature 383, multi-workers 570, PREVRANDAO 574,
# leader-seeded ordering 567, sub-second timestamps 747). Forwarding the same values the
# lanes above use overrides those compiled constants and is what keeps this lane differing from
# `test-epochs` in exactly one dimension — the governance-Safe fork. (adiri also compiles in
# CONSENSUS_REGISTRY_FORK_EPOCH = 407 and ADIRI_DUP_BATCH_EPOCH = 160; the first is far outside a
# 3-epoch run, the second only changes duplicate-batch attribution, which this lane never
# produces.) The test itself runs at chain id 2017, which an adiri binary requires and every
# other lane must not use.
test-e2e-governance-safe: build-e2e-bin-adiri
	TN_BIN_PATH="$(E2E_BIN_ADIRI)" TN_E2E_ADIRI_BIN=1 TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_E2E_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all test_governance_safe_fork ;

# run the MDBX to tn-lmdb reth database migration on live validators
# (crates/e2e-tests/tests/it/reth_db_migration.rs): the committee starts on the MDBX e2e binary,
# then each validator in turn restarts on the default (tn-lmdb) e2e binary and must migrate its
# reth database and follow the chain. Both binaries are built from this tree, in these roles:
#   TN_BIN_PATH_PREV = E2E_BIN_MDBX  the `mdbx` build, reth database on MDBX (what a node runs now)
#   TN_BIN_PATH      = E2E_BIN       the default build, tn-lmdb (what the node is upgraded to)
# TN_E2E_TN_LMDB_BIN=1 is the marker the test reads to tell this lane from `make test-e2e`, which
# selects every #[ignore] test with TN_BIN_PATH at the default binary and no MDBX previous binary;
# without it the test skips.
.PHONY: test-e2e-reth-migration
test-e2e-reth-migration: build-e2e-bin build-e2e-bin-mdbx
	TN_BIN_PATH="$(E2E_BIN)" TN_BIN_PATH_PREV="$(E2E_BIN_MDBX)" TN_E2E_TN_LMDB_BIN=1 TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all reth_db_migration:: ;

# run the execution database rebuild (crates/e2e-tests/tests/it/resync.rs): a committee starts on
# TN_RESYNC_BIN_PREV (an MDBX reth database), validator-4 is upgraded in place to the default
# (tn-lmdb) e2e binary (its reth database migrates, and its consensus database too when PREV
# predates tndb), then stopped, reset with `db reset-execution --force`, and started again: it
# must rebuild its execution database from genesis, rejoin the committee, and agree with
# validator-1 (still on PREV) on every block and on historical reads. TN_E2E_TN_LMDB_BIN=1
# declares TN_BIN_PATH the tn-lmdb build (see test-e2e-reth-migration).
#
# TN_RESYNC_BIN_PREV defaults to this tree's MDBX e2e binary. The release the network runs is the
# real PREV: make build-e2e-bin-prev TN_PREV_REF=v0.17.0-adiri, then
# make test-e2e-resync TN_RESYNC_BIN_PREV=$(E2E_BIN_PREV). It peers with this tree, keeps its
# consensus database in tndb already, and writes no storage layout marker, so the upgraded
# validator migrates its reth database and records the marker.
TN_RESYNC_BIN_PREV ?= $(E2E_BIN_MDBX)

.PHONY: test-e2e-resync
test-e2e-resync: build-e2e-bin build-e2e-bin-mdbx
	@test -x "$(TN_RESYNC_BIN_PREV)" || { echo "no previous node binary at $(TN_RESYNC_BIN_PREV)" ; exit 1 ; }
	TN_BIN_PATH="$(E2E_BIN)" TN_BIN_PATH_PREV="$(TN_RESYNC_BIN_PREV)" TN_E2E_TN_LMDB_BIN=1 TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all resync:: ;

# run tests with coverage (using llvm-cov + nextest)
coverage:
	cargo llvm-cov nextest --workspace --no-fail-fast ;

# generate HTML coverage report
coverage-html:
	cargo llvm-cov nextest --workspace --no-fail-fast --html ;
	@echo "Coverage report: target/llvm-cov/html/index.html"

# format using the nightly toolchain pinned in rust-nightly
fmt:
	cargo +$(NIGHTLY) fmt --all ;

# lint what CI lints: the three passes of `./etc/ci-lanes.sh clippy` (the release graph; the
# workspace's every target with every feature, which runs reth on MDBX; and with every feature but
# `mdbx`, the default tn-lmdb arms), under the lane's flags (nightly toolchain pinned in
# rust-nightly)
clippy:
	./etc/ci-lanes.sh clippy ;

# apply clippy's fixes to the code of both reth backends: every feature (the `mdbx` arms), then
# the default features (the tn-lmdb arms `--all-features` never compiles)
clippy-fix:
	cargo +$(NIGHTLY) clippy --workspace --all-targets --all-features --fix ;
	cargo +$(NIGHTLY) clippy --workspace --all-targets --fix ;

# log docker in to ghcr.io as your GitHub user; docker prompts for the password:
# paste a classic PAT with write:packages only, never the gh token
docker-login:
	docker login ghcr.io --username "$$(gh api user --jq .login)" ;

# build and push an ad-hoc adiri image for amd64 and arm64 as dev-adiri-$(TAG)
# CARGO_FEATURES=adiri compiles in the epoch-gated testnet fork logic. The authoritative
# list is crates/types/src/forks.rs; a running node logs its compiled schedule at startup
# (target "cli", "fork schedule (adiri)").
docker-adiri:
	docker buildx build -f ./etc/Dockerfile --build-arg CARGO_FEATURES=adiri --build-arg "GIT_SHA=$(GIT_SHA)" --platform linux/amd64,linux/arm64 --no-cache -t "$(GHCR_IMAGE):dev-adiri-$(TAG)" . --push ;

# build and push an ad-hoc devnet image for amd64 and arm64 as dev-devnet-$(TAG)
# CARGO_FEATURES=faucet compiles in the faucet support only. A faucet build refuses mainnet
# (chain id 731) and starts on any other chain but adiri only with --allow-faucet-on-chain
# (TN_ALLOW_FAUCET_ON_CHAIN=true).
docker-devnet:
	docker buildx build -f ./etc/Dockerfile --build-arg CARGO_FEATURES=faucet --build-arg "GIT_SHA=$(GIT_SHA)" --platform linux/amd64,linux/arm64 --no-cache -t "$(GHCR_IMAGE):dev-devnet-$(TAG)" . --push ;

# build and push ad-hoc edge service images for amd64 and arm64 as dev-worker-gateway-$(TAG) and
# dev-node-record-api-$(TAG). Neither binary has cargo features, so one image serves every
# network. These are unsigned; the signed images come from make release-build. node-record-api
# needs make init-submodules first: tn-config embeds the tn-contracts artifacts at compile time.
docker-worker-gateway:
	docker buildx build -f ./bin/worker-gateway/Dockerfile --build-arg "GIT_SHA=$(GIT_SHA)" --platform linux/amd64,linux/arm64 --no-cache -t "$(GHCR_IMAGE):dev-worker-gateway-$(TAG)" . --push ;

docker-node-record-api:
	docker buildx build -f ./bin/node-record-api/Dockerfile --build-arg "GIT_SHA=$(GIT_SHA)" --platform linux/amd64,linux/arm64 --no-cache -t "$(GHCR_IMAGE):dev-node-record-api-$(TAG)" . --push ;

# push the local ad-hoc adiri image to $(GHCR_IMAGE)
docker-push:
	docker push "$(GHCR_IMAGE):dev-adiri-$(TAG)" ;

# docker buildx used for multiple processor image building
docker-builder:
	docker buildx use tn-builder || docker buildx create --name tn-builder --use ;

# inpect and bootstrap docker buildx for multiple processor image building
docker-builder-init:
	docker buildx inspect --bootstrap ;

# bring docker compose up
up:
	docker compose -f ./etc/compose.yaml up --build --remove-orphans --detach ;

# bring docker compose down
down:
	docker compose -f ./etc/compose.yaml down --remove-orphans -v ;

# alternative approach to run 4 local validator nodes outside of docker on local machine
validators:
	./etc/local-testnet.sh ;

# init submodules
init-submodules:
	git submodule update --init --recursive ;

# update tn-contracts submodule
update-tn-contracts:
	git submodule update --remote tn-contracts;

# revert submodule - useful for excluding updates on a particular branch
revert-submodule:
	@echo "Reverting submodule pointer in tn-contracts..."
	$(eval COMMIT_SHA := $(shell git ls-tree HEAD tn-contracts | awk '{print $$3}'))
	@echo "Checking out $(COMMIT_SHA)"
	cd tn-contracts && git checkout $(COMMIT_SHA)

# workspace tests that don't require faucet credentials
public-tests: build-e2e-bin
	TN_BIN_PATH="$(E2E_BIN)" cargo nextest run --workspace --no-fail-fast ;
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run -p e2e-tests --test it --run-ignored all test_epoch ;
	TN_BIN_PATH="$(E2E_BIN)" TN_SEED_SIGNATURE_FORK_EPOCH=$(TN_SEED_SIGNATURE_FORK_EPOCH) TN_MULTI_WORKERS_FORK_EPOCH=$(TN_MULTI_WORKERS_FORK_EPOCH) TN_PREVRANDAO_FORK_EPOCH=$(TN_PREVRANDAO_FORK_EPOCH) TN_LEADER_SEEDED_ORDERING_FORK_EPOCH=$(TN_LEADER_SEEDED_ORDERING_FORK_EPOCH) TN_SUBSECOND_TIMESTAMP_FORK_EPOCH=$(TN_SUBSECOND_TIMESTAMP_FORK_EPOCH) TN_GOVERNANCE_SAFE_FORK_EPOCH=$(TN_GOVERNANCE_SAFE_FORK_EPOCH) cargo nextest run --run-ignored all test_restarts ;

# local checks to ensure PR is ready
pr:
	make fmt && \
	make clippy && \
	make public-tests

# strip ANSI color codes and timestamps from a log file
# usage: make clean-logs LOG_FILE=path/to/logfile.log
clean-logs:
	@if [ -z "$(LOG_FILE)" ]; then \
		echo "Error: LOG_FILE is required. Usage: make clean-logs LOG_FILE=/path/to/file.log"; \
		exit 1; \
	fi
	sed -i '' -E "s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]+Z //g; s/\x1B\[([0-9]{1,3}(;[0-9]{1,3})*)?[mGK]//g" $(LOG_FILE)

# build the docs book and open it in the default browser
book:
	mdbook build docs --open ;

# serve the docs book at localhost:3000 with live reload
book-serve:
	mdbook serve docs --open ;

# release pipeline: every step runs etc/release.sh, which parses and checks TAG.
# Runbook: docs/src/maintainers/releasing.md.
release-prep release-tag release-build release-sign release-verify release-publish:
	@test "$(origin TAG)" != file || { echo "usage: make $@ TAG=vX.Y.Z[-adiri][-rcN]"; exit 2; }
	./etc/release.sh $(patsubst release-%,%,$@) "$(TAG)"

# one-time maintainer setup for the release signing key; runbook: docs/src/maintainers/yubikey-setup.md
# The script belongs to tn-release-signing, which this repository carries as the release
# submodule. It works only from the root of a checkout of that repository, so it runs from
# release/. The allowlist file it stages goes to tn-release-signing as a pull request, and the
# key signs releases here once that merges and the release submodule pointer moves past it.
yubikey-setup:
	@test -f release/yubikey-setup.sh || { echo "run git submodule update --init -- release first"; exit 2; }
	cd release && ./yubikey-setup.sh run

# Constructs bash 3.2 lacks, as one awk extended regular expression for release-lint: mapfile,
# readarray, declare -A and local -A, declare -g (also inside a flag cluster such as -gA), the
# ${x,,} and ${x^^} case modifications, ;;&, &>> and |&.
BASH32_LACKS := (^|[^[:alnum:]_])(mapfile|readarray)([^[:alnum:]_]|$$)|(^|[^[:alnum:]_])(declare|local)([[:space:]]+-[[:alpha:]]+)*[[:space:]]+-[[:alpha:]]*A|(^|[^[:alnum:]_])declare([[:space:]]+-[[:alpha:]]+)*[[:space:]]+-[[:alpha:]]*g|\$$\{[^}]*(,,|\^\^)|;;&|&>>|[|]&

# lint the release workflows and scripts with pinned actionlint and shellcheck images; the
# scripts in the release submodule are linted in their own repository.
# etc/release.sh also runs on maintainers' Macs, whose bash is 3.2. bash -n in the pinned bash 3.2
# image rejects the syntax 3.2 cannot parse; mapfile, declare -A and ${x,,} parse there and only
# fail when they run, so the awk step after it refuses every line matching BASH32_LACKS. It
# strips comments first (a whole comment line, or a # after whitespace), so a comment that
# names these constructs passes.
release-lint:
	docker run --rm --network none -u "$$(id -u):$$(id -g)" -v "$(ROOT_DIR):/repo:ro" -w /repo $(ACTIONLINT_IMAGE) -color .github/workflows/release.yaml .github/workflows/docs.yaml
	docker run --rm --network none -u "$$(id -u):$$(id -g)" -v "$(ROOT_DIR):/repo:ro" -w /repo $(SHELLCHECK_IMAGE) shellcheck -x -S style etc/release.sh .github/scripts/verify_commit_hash.sh
	docker run --rm --network none -u "$$(id -u):$$(id -g)" -v "$(ROOT_DIR):/repo:ro" -w /repo $(BASH32_IMAGE) bash -n etc/release.sh
	docker run --rm --network none -u "$$(id -u):$$(id -g)" -v "$(ROOT_DIR):/repo:ro" -w /repo $(BASH32_IMAGE) awk '{ s = $$0; sub(/^[[:space:]]*#.*/, "", s); sub(/[[:space:]]#.*/, "", s) } s ~ /$(BASH32_LACKS)/ { print FILENAME ":" FNR ": bash 3.2 lacks a construct on this line: " $$0; bad = 1 } END { exit bad }' etc/release.sh
