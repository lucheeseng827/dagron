# dagron-step-csv — clean a CSV with a declarative YAML recipe (CSV_RECIPE) as a
# task. One image for every pipeline: a pipeline ships a recipe, not an image.
# Context is the module root (matches the other OSS images):
#   docker build -t dagron-step-csv -f crates/dagron-step-csv/Dockerfile .
#
# Built with the `object-store` feature, unlike the crate's default: an image is
# where s3://, gs:// and az:// inputs and outputs, and csv-stats.json through
# dagron's artifact API, are wanted; a source build vendoring the binary for
# local files need not carry the cloud clients.
#
# Name it as a task's `docker_image`, or copy the binary into the image a task
# already runs:
#   COPY --from=mancube/dagron-step-csv:<version> \
#        /usr/local/bin/dagron-step-csv /usr/local/bin/dagron-step-csv
FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app/crates/dagron-step-csv
COPY crates/dagron-logging /app/crates/dagron-logging
COPY crates/dagron-recipe /app/crates/dagron-recipe
COPY crates/dagron-files /app/crates/dagron-files
COPY crates/dagron-step-csv/Cargo.toml ./Cargo.toml
# The workspace's lock, so the image is built from the versions CI tested
# rather than whatever resolves on the day. Not `--locked`: built alone, the
# crate needs fewer packages than the workspace locks, and cargo prunes them.
COPY Cargo.lock ./Cargo.lock
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && : > src/lib.rs \
    && cargo build --release --features object-store,parquet,compression --bin dagron-step-csv
COPY crates/dagron-step-csv/src ./src
# The release this is built for, which the binary answers `--version` with. A
# release's build passes it, and any other build says `dev`. Declared here,
# just before the build, so that the layers above are reused across versions.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --features object-store,parquet,compression --bin dagron-step-csv

# ── Runtime: distroless/cc (glibc, no shell / package manager) ──────────────────
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/crates/dagron-step-csv/target/release/dagron-step-csv \
     /usr/local/bin/dagron-step-csv
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv. dagron's Docker
# executor keeps an image's entrypoint and appends the command to it, while
# Kubernetes and the local executor run the command as it is; with an
# entrypoint here the documented `command: ["dagron-step-csv"]` would reach the
# binary with its own name as its first argument, on Docker alone. The binary
# is the default command instead, so a bare `docker run` still runs it.
# crates/dagron-executor/tests/step_images.rs holds every step image to this.
CMD ["/usr/local/bin/dagron-step-csv"]
