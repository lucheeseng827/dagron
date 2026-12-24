# dagron-step-sql — run one SQL statement as a task, with a bounded result
# contract (nothing to stdout in exec, one bounded value in scalar, NDJSON into
# $DAGRON_ARTIFACTS in rows).
# Context is the module root (matches the other OSS images):
#   podman build -t dagron-step-sql -f crates/dagron-step-sql/Dockerfile .
#
# Built with BOTH wire features, unlike the crate's default. The crate defaults
# to HTTP only (ClickHouse and Trino need no driver, and a wire driver is a large
# dependency for a task image that may never speak one); an image is the
# opposite trade — one image covering all three wires beats three images a user
# has to pick between.
#
# Normal use is to copy the binary into whatever image the task already runs:
#   COPY --from=mancube/dagron-step-sql:0.10 \
#        /usr/local/bin/dagron-step-sql /usr/local/bin/dagron-step-sql
FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app/crates/dagron-step-sql
COPY crates/dagron-digest /app/crates/dagron-digest
COPY crates/dagron-bisect /app/crates/dagron-bisect
COPY crates/dagron-receipt /app/crates/dagron-receipt
COPY crates/dagron-logging /app/crates/dagron-logging
COPY crates/dagron-recipe /app/crates/dagron-recipe
COPY crates/dagron-extract /app/crates/dagron-extract
COPY crates/dagron-files /app/crates/dagron-files
COPY crates/dagron-step-sql/Cargo.toml ./Cargo.toml
# The workspace's lock, so the image is built from the versions CI tested (and
# the MSRV job checked): `export` brings in parquet, object_store and the
# codecs, which would otherwise resolve to whatever is newest on the day.
# Not `--locked`: built alone, the crate needs fewer packages than the
# workspace locks, and cargo prunes them.
COPY Cargo.lock ./Cargo.lock
RUN apt-get update -q && apt-get install -y -q --no-install-recommends \
      pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && : > src/lib.rs \
    && cargo build --release --features mysql,postgres,export --bin dagron-step-sql
COPY crates/dagron-step-sql/src ./src
# The release this is built for, which the binary answers `--version` with. A
# release's build passes it, and any other build says `dev`. Declared here,
# just before the build, so that the layers above are reused across versions.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --features mysql,postgres,export --bin dagron-step-sql

# ── Runtime: distroless/cc (glibc, no shell / package manager) ──────────────────
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/crates/dagron-step-sql/target/release/dagron-step-sql \
     /usr/local/bin/dagron-step-sql
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv. dagron's Docker
# executor keeps an image's entrypoint and appends the command to it, while
# Kubernetes and the local executor run the command as it is; with an
# entrypoint here the documented `command: ["dagron-step-sql", ...]` would reach the
# binary with its own name as its first argument, on Docker alone. The binary
# is the default command instead, so a bare `docker run` still runs it.
# crates/dagron-executor/tests/step_images.rs holds every step image to this.
CMD ["/usr/local/bin/dagron-step-sql"]
