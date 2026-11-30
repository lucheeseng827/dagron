# dagron-step-http — page through a JSON API declaratively and land its records
# as JSON lines (the extract half of extract → clean). One image for every API
# extract: a pipeline ships a spec (HTTP_EXTRACT), not a script.
# Context is the module root (matches the other OSS images):
#   docker build -t dagron-step-http -f crates/dagron-step-http/Dockerfile .
#
# Built with `object-store` and `compression`, unlike the crate's default: an
# image is where s3://, gs:// and az:// outputs, and .gz/.zst, are wanted.
FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app/crates/dagron-step-http
COPY crates/dagron-logging /app/crates/dagron-logging
COPY crates/dagron-recipe /app/crates/dagron-recipe
COPY crates/dagron-extract /app/crates/dagron-extract
COPY crates/dagron-files /app/crates/dagron-files
COPY crates/dagron-step-http/Cargo.toml ./Cargo.toml
# The workspace's lock, so the image is built from the versions CI tested.
# Not `--locked`: built alone, the crate needs fewer packages than the
# workspace locks, and cargo prunes them.
COPY Cargo.lock ./Cargo.lock
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && : > src/lib.rs \
    && cargo build --release --features object-store,compression --bin dagron-step-http
COPY crates/dagron-step-http/src ./src
# The release this is built for, which the binary answers `--version` with.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --features object-store,compression --bin dagron-step-http

# ── Runtime: distroless/cc (glibc, no shell / package manager) ──────────────────
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/crates/dagron-step-http/target/release/dagron-step-http \
     /usr/local/bin/dagron-step-http
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv, on every executor, as
# for the other step images: `command: ["dagron-step-http"]`.
CMD ["/usr/local/bin/dagron-step-http"]
