# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Andrew Stevens

# The syntax line above is pinned by tag and digest as well. Dependabot does
# not update it, so move its digest by hand.

# ---------- Stage 1: planner ----------
# cargo-chef computes a recipe so the dependency build can be cached
# independently of the application source.
#
# Pinned by tag and digest. The digest fixes the exact image, so a tag that is
# moved upstream cannot change what this stage builds with; the tag stays so the
# version is readable, but the builder ignores it when a digest is present.
# Change the two together, and use the digest of the multi-platform index (the
# one `docker buildx imagetools inspect` prints as Digest), not that of a
# single-platform manifest.
#
# The tag must track `rust-version` in Cargo.toml. Building the MSRV crate on
# an older toolchain than the manifest demands fails late and confusingly.
# Upstream stops rebuilding a Rust tag once a newer release is out, so
# Dependabot proposes nothing for this one: move its tag and digest by hand
# when `rust-version` moves.
#
# The builder stays on Debian 12 while the runtime image below is Debian 13.
# A binary linked against an older glibc runs on a newer one, so a binary
# built here runs on Debian 13; the reverse is not guaranteed.
#
# Pinning covers the base images and the syntax frontend. Still taken by
# version or at build time: the builder's apt packages, cargo-chef from
# crates.io, the BuildKit that runs the build, and the step images in
# cloudbuild.yaml. A digest fixes what an image contains, not who published it.
FROM rust:1.88-slim-bookworm@sha256:38bc5a86d998772d4aec2348656ed21438d20fcdce2795b56ca434cf21430d89 AS chef
RUN cargo install cargo-chef --locked --version 0.1.71
WORKDIR /app

FROM chef AS planner
# `Cargo.lock`, not `Cargo.lock*`. The glob makes a missing lockfile a silent
# no-op, and the build then resolves fresh dependencies instead of failing,
# which is the opposite of what --locked is for.
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
RUN cargo chef prepare --recipe-path recipe.json

# ---------- Stage 2: builder ----------
FROM chef AS builder
ARG SQLX_OFFLINE=true
ENV SQLX_OFFLINE=${SQLX_OFFLINE}

# No OpenSSL headers here. TLS is rustls over ring, which builds without a
# system OpenSSL, and Cargo.lock contains no `openssl`, `openssl-sys`,
# `native-tls` or `openssl-probe`. Installing libssl-dev anyway added packages
# to the builder that nothing linked against, and it invited a future
# dependency to quietly pick the OpenSSL path because it happened to be
# available. If a build ever fails for want of these, check what pulled in a
# native-tls backend before adding them back.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=planner /app/recipe.json recipe.json
# --locked here as well as on the real build below. The cook step is what
# actually resolves and compiles the dependency graph, so without it the cached
# layer can be built from versions the lockfile never named.
RUN cargo chef cook --release --locked --recipe-path recipe.json

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
COPY assets ./assets
COPY LICENSE ./LICENSE

RUN cargo build --release --locked --bin tollgate

# ---------- Stage 3: runtime ----------
# Distroless cc gives us libc + ca-certificates without a shell or package
# manager. Non-root by default; read-only filesystem friendly.
#
# Pinned by tag and digest, as the builder base above. The digest does not
# follow later rebuilds of `:nonroot`: a base-image security fix reaches this
# image only when the digest here is moved to a rebuilt image, and rebuilding
# an existing release does not pick one up. Dependabot proposes that move when
# the tag is rebuilt.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:46bae1955087b0be4992274c775bbc94896c664fad4a45c0ab0cbbb6d4cf47ea

# Version and revision come from the build, because the image cannot know them
# on its own. Defaults are deliberately not-a-real-version: an image labelled
# 0.0.0-dev is obviously unlabelled, whereas a stale hardcoded number reads as
# true and misidentifies what is running. CI should pass the real values, e.g.
# --build-arg VERSION=$(git describe --tags) --build-arg REVISION=$GITHUB_SHA.
ARG VERSION=0.0.0-dev
ARG REVISION=unknown

# OCI labels so a pulled image can say what it is without consulting a build
# log. Registries, scanners and `docker inspect` all read these, and an image
# in Artifact Registry otherwise carries nothing that ties it back to a commit.
LABEL org.opencontainers.image.title="tollgate" \
      org.opencontainers.image.description="AI gateway and spend-control proxy for LLM providers" \
      org.opencontainers.image.source="https://github.com/sakura-sky/tollgate" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"

COPY --from=builder /app/target/release/tollgate /usr/local/bin/tollgate
COPY --from=builder /app/migrations /opt/tollgate/migrations
COPY --from=builder /app/LICENSE /opt/tollgate/LICENSE

USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/tollgate"]
CMD ["serve"]
