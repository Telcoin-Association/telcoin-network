# Base images are pinned by digest, so a re-pushed tag cannot change a release build. Each
# reference keeps its tag for readers; with a digest present, Docker pulls by the digest and
# ignores the tag. To move to a newer image, look up the multi-platform index digest of the tag
# and replace the digest after it:
#   docker buildx imagetools inspect <image>:<tag> --format '{{json .Manifest.Digest}}'
# rust:1.94-slim-bookworm, index digest as of 2026-10-15
FROM rust:1.94-slim-bookworm@sha256:cf9dd0ec73e75f827fe59123fff9dc65af1a1c8363c3c31ee8d7f8ad0b6a5fb2 AS builder

# The exact toolchain the image above ships (rustc 1.94.1), so rustup never downloads one at
# build time; a channel such as 1.94 makes it fetch that channel's manifest. Change it with the
# base image: docker run --rm <image> rustc --version
ENV RUSTUP_TOOLCHAIN=1.94.1

# Strip symbols+debuginfo from the release binary. Scoped to this build only, so the
# workspace's release profile (CI, local) is unchanged.
ENV CARGO_PROFILE_RELEASE_STRIP=true

# Link with mold (installed below), which is multithreaded and much faster than the default
# linker on the node binary's final link. Set through RUSTFLAGS rather than a per-target linker
# so it applies to amd64 and arm64 builds alike; gcc 12 on bookworm accepts -fuse-ld=mold for
# both. mold emits standard ELF, so the binary behaves the same. Docker builds only.
# RUSTFLAGS from the environment replaces, rather than extends, any build.rustflags or
# target.<triple>.rustflags in .cargo/config.toml, for every crate and build script in this
# build. That config sets no rustflags today, only profiles and an [env] entry, which cargo
# applies in this build too; a rustflags entry added there must be repeated here or Docker builds
# silently drop it.
ENV RUSTFLAGS="-C link-arg=-fuse-ld=mold"

WORKDIR /usr/src/telcoin-network

# Cargo features for the node build. Empty by default. Ad-hoc images: `make docker-adiri`
# passes adiri, `make docker-devnet` passes faucet. Releases: `etc/release.sh build` passes
# the tag's channel features (adiri for -adiri tags, none for mainnet).
ARG CARGO_FEATURES=

# Commit hash for the version string, injected as a vergen override (see
# crates/telcoin-network-cli/build.rs). Lets the build skip git entirely, so neither the
# .git dir nor the git binary is needed. Defaults to `unknown` for the compose build.
ARG GIT_SHA=unknown
ENV VERGEN_GIT_SHA=${GIT_SHA}

# build dependencies (no libssl-dev / libapr1-dev: the node uses rustls and links no
# OpenSSL or APR — verified against Cargo.lock).
RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    libclang-16-dev \
    mold \
    pkg-config && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Copy the whole workspace. A .dockerignore keeps target/, .git/, .env and dev junk out, so
# new workspace members are picked up automatically and can never silently break this build.
COPY . .

# move binary out of cache for subsequent build steps
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=./target,sharing=locked \
    rm -rf /usr/local/cargo/registry/src \
    && cargo build -p telcoin-network --bin telcoin-network --release --locked ${CARGO_FEATURES:+--features ${CARGO_FEATURES}} \
    && mv ./target/release/telcoin-network /tmp/

# production image
# debian:bookworm-slim, index digest as of 2026-10-15 (pinned like the builder above)
FROM debian:bookworm-slim@sha256:7c7b2c966bc9ee8cedfeef67e0e279108992c77681fa595db4a9d65c06ccc587

# OCI image annotations — these link the ghcr.io package page back to the
# repo and let `docker inspect` self-report version + revision. `etc/release.sh build`
# adds version and revision labels per tag; the defaults make ad-hoc builds inspectable.
LABEL org.opencontainers.image.source="https://github.com/Telcoin-Association/telcoin-network" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.title="telcoin-network" \
      org.opencontainers.image.description="Telcoin Network node — DAG-based BFT consensus + EVM execution"

# ca-certificates for outbound rustls TLS (faucet / OTLP exporters). No libssl3 / libapr1:
# unused by the binary. bash + coreutils ship in the base and are required by
# etc/setup_validator.sh and etc/genesis.sh.
RUN apt-get update && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# specify user id for nonroot
ENV USER_ID=1101

# Create a non-root user (uid 1101; compose chowns data to 1101 and runs the node as 1101:1101)
RUN useradd -u $USER_ID -U -ms /bin/bash nonroot
USER nonroot

# copy binary
COPY --from=builder /tmp/telcoin-network /usr/local/bin/telcoin

# default
CMD ["telcoin", "node"]
