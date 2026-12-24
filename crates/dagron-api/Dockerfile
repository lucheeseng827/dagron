# dagron-api — authenticated UI gateway. Depends on the sibling `dagron-logging`
# crate (path dep), so the build context is the module_54 root:
#   podman build -t dagron-api -f crates/dagron-api/Dockerfile .
# ── Console: the web UI, built as a fully static site and served by dagron-api ──
#
# The console used to ship as its own image (mancube/dagron-frontend, 281 MB of
# Node runtime) whose only jobs were serving files and proxying /api. It never
# needed a server: 47 of its 65 sources are "use client", it uses no server-only
# Next API, and every request goes through `BASE = "/api"` — a relative path. So
# it is exported (`output: "export"`) and handed to the Rust binary instead.
#
# Removing the proxy is not just a size win. Next's rewrites() buffers responses
# and never flushes headers for an infinite text/event-stream, so /api/events/stream
# hung and the console reported "Offline" against a healthy API. Same-origin here,
# the stream opens immediately.
FROM node:22-slim AS console
WORKDIR /web
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
ENV NEXT_TELEMETRY_DISABLED=1
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app
# dagron-api builds standalone — its own crate, not via the module workspace. It
# only needs sibling path deps (dagron-logging, dagron-identity, dagron-crypto,
# dagron-artifact, dagron-state), so we deliberately do NOT copy the workspace
# root Cargo.toml (which would pull in the unrelated engine libs). The in-image
# layout mirrors crates/ so the path deps resolve.
#
# This list is load-bearing and silent when wrong: adding a path dep to
# dagron-api's Cargo.toml without adding it here fails the image build with
# "failed to read /app/crates/<dep>/Cargo.toml", and only at image-build time —
# `cargo build` on a dev box resolves it through the workspace and stays green.
# (dagron-crypto was the same miss in #671; dagron-artifact arrived with the
# artifact routes in #709/#714; dagron-state with the M6 state plan in #1040.)
COPY crates/dagron-logging/ ./crates/dagron-logging/
COPY crates/dagron-identity/ ./crates/dagron-identity/
COPY crates/dagron-crypto/ ./crates/dagron-crypto/
COPY crates/dagron-artifact/ ./crates/dagron-artifact/
COPY crates/dagron-state/ ./crates/dagron-state/
COPY crates/dagron-core/ ./crates/dagron-core/
COPY crates/dagron-recipe/ ./crates/dagron-recipe/
COPY crates/dagron-extract/ ./crates/dagron-extract/
COPY crates/dagron-api/Cargo.toml ./crates/dagron-api/Cargo.toml
# The module's lockfile, so the image builds the dependency versions CI tested
# (dagron-ee-build.yml's api-ee job checks this crate `--locked` against it).
# Without it, cargo resolves the newest compatible version of everything at
# image-build time, versions nothing had tested.
# NOT `--locked` below, on purpose: this lock is the whole workspace's, and the
# standalone crate prunes the packages it does not use, which `--locked`
# refuses ("cannot update the lock file"). Pruning should only remove entries;
# the check after the first build below holds it to that, and fails the image
# if cargo added or moved any version. A copy of the lock as committed is kept
# for it.
COPY Cargo.lock ./crates/dagron-api/Cargo.lock
COPY Cargo.lock /tmp/Cargo.lock.tested
WORKDIR /app/crates/dagron-api
# Cargo features for the api binary, comma-separated. Empty is the lean build:
# local artifacts and archives only, no span delivery. The published image is
# built with `otel,archive-s3,archive-gcs,archive-azure` (the release
# workflow passes them): the three object stores and OTLP delivery. Pass
# `enterprise` for the enterprise build (unlocks the audit trail + flips the
# reported edition to "enterprise").
ARG CARGO_FEATURES=
# Compile dependencies against a stub main first so this layer is cached and a
# source-only change doesn't force a full dependency rebuild.
RUN mkdir src && echo "fn main() {}" > src/main.rs && cargo build --release --bin dagron-api ${CARGO_FEATURES:+--features $CARGO_FEATURES}
# Every package the build resolved, as (name, version, source, checksum), must
# be in the committed lock: one that is not is a crate nothing in CI tested, and
# the image fails here rather than ship it. scripts/lock-subset.sh does the
# comparison (POSIX sh, so the RUN default, dash here, runs it), and an empty
# resolved set fails too, so a missing lock cannot pass by comparing nothing.
# dagron-ee-build.yml's api-ee job runs the same script on pull requests,
# against this layout pruned the same way. Copied after the dependency build,
# so a change to it does not rebuild the dependencies.
COPY scripts/lock-subset.sh /usr/local/bin/lock-subset.sh
RUN sh /usr/local/bin/lock-subset.sh /tmp/Cargo.lock.tested Cargo.lock
COPY crates/dagron-api/src ./src
# The release this is built for, which the binary answers `--version` with. A
# release's build passes it, and any other build says `dev`. Declared here,
# just before the build, so that the layers above are reused across versions.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
# Bust the stub's mtime so cargo rebuilds the real binary (deps stay cached).
RUN touch src/main.rs && cargo build --release --bin dagron-api ${CARGO_FEATURES:+--features $CARGO_FEATURES}

# Non-root-owned /artifacts to COPY into the shell-less runtime. The gateway writes an
# approval's `approved.sha256` here and serves artifacts from it; a volume mounted over a
# path the image lacks would be created root-owned and unwritable as 65532.
# Group 0 with the owner's rights: OpenShift runs the image as an arbitrary uid
# in group 0.
RUN mkdir -p /seed/artifacts && chown -R 65532:0 /seed && chmod -R g=u /seed

# ── Runtime: distroless/cc (glibc, no shell) ────────────────────────────────────
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/crates/dagron-api/target/release/dagron-api /usr/local/bin/dagron-api
# --chmod: a directory COPY makes is 0755 whatever its source's mode, and
# OpenShift's uid writes here as group 0.
COPY --from=builder --chown=65532:0 --chmod=775 /seed/artifacts /artifacts
# Served at / by the binary; override the location with DAGRON_CONSOLE_DIR.
# Absent = API-only, which is what a `cargo run` on a dev box gets.
COPY --from=console /web/out /usr/share/dagron/console
ENV PORT=8080
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/dagron-api"]
