# syntax=docker/dockerfile:1
#
# The Argo CD plugin for Scarab. An org admin installs it like any plugin:
# manifest.json from this repository at a commit, and this image pinned by
# digest. The plugin runtime runs it in the `scarab-plugins` namespace under
# the restricted Pod Security profile. .github/workflows/image.yml publishes
# it as ghcr.io/scarab-ci/plugin-argocd.
#
# Distroless, uid 65532, nothing but the binary, libc and CA roots. It runs on
# the read-only root the runtime sets and has no shell. It writes only to
# /data, when the installation has storage mounted there. The step panel's
# page is built into the binary (src/ui/assets), so `COPY src` carries it.
#
#   docker build -t plugin-argocd .

# --- builder ---------------------------------------------------------------
FROM rust:1-bookworm AS chef

RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

# Pin the toolchain before the sources so it caches independently.
COPY rust-toolchain.toml ./
RUN rustc --version
RUN cargo install cargo-chef --locked --version 0.1.78

# Dependency caching (cargo-chef): the cooked dependency graph is a layer
# keyed only by the manifest and lockfile, so a source-only change reuses it.
FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
COPY --from=planner /src/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bin scarab-plugin-argocd \
    && cp target/release/scarab-plugin-argocd /usr/local/bin/scarab-plugin-argocd

# --- the plugin image ------------------------------------------------------
# Debian 12 distroless `cc`, matching the bookworm builder's glibc. Everything
# is rustls (no OpenSSL); CA roots are there for an https broker.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS plugin
COPY --from=builder /usr/local/bin/scarab-plugin-argocd /usr/local/bin/scarab-plugin-argocd
# Numeric, so `runAsNonRoot` can verify it without resolving a name.
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/scarab-plugin-argocd"]
