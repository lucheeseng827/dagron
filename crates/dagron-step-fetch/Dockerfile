# dagron-step-fetch — copy a partner's file drop (SFTP, FTPS, HTTPS) into the
# landing location, byte for byte, each file whole (the extract half of
# extract → clean, for files). One image for every file drop: a pipeline ships
# a spec (`step: file-fetch` and its `with:`), not a script.
# Context is the module root (matches the other OSS images):
#   docker build -t dagron-step-fetch -f crates/dagron-step-fetch/Dockerfile .
#
# Built with `object-store`, unlike the crate's default: an image is where
# s3://, gs:// and az:// outputs are wanted.
FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app/crates/dagron-step-fetch
COPY crates/dagron-logging /app/crates/dagron-logging
COPY crates/dagron-recipe /app/crates/dagron-recipe
COPY crates/dagron-extract /app/crates/dagron-extract
COPY crates/dagron-files /app/crates/dagron-files
COPY crates/dagron-step-fetch/Cargo.toml ./Cargo.toml
# The workspace's lock, so the image is built from the versions CI tested.
# Not `--locked`: built alone, the crate needs fewer packages than the
# workspace locks, and cargo prunes them.
COPY Cargo.lock ./Cargo.lock
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --features object-store --bin dagron-step-fetch
COPY crates/dagron-step-fetch/src ./src
# The release this is built for, which the binary answers `--version` with.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN touch src/main.rs \
    && cargo build --release --features object-store --bin dagron-step-fetch

# ── Runtime: Debian slim, for OpenSSH's sftp ────────────────────────────────────
# Not distroless, as the other step images are: SFTP is OpenSSH's own client
# (the reference implementation, so whatever server a partner runs, it speaks
# it), which the step runs with a configuration of its own. ca-certificates for
# FTPS and HTTPS sources (the binary's own rustls) that `ca_cert` pins none
# for. The user has a home directory, as ssh expects one.
FROM debian:bookworm-slim
RUN apt-get update -q \
    && apt-get install -y -q --no-install-recommends openssh-client ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --create-home --home-dir /home/dagron --shell /usr/sbin/nologin dagron
COPY --from=builder /app/crates/dagron-step-fetch/target/release/dagron-step-fetch \
     /usr/local/bin/dagron-step-fetch
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv, on every executor, as
# for the other step images: `command: ["dagron-step-fetch"]`.
CMD ["/usr/local/bin/dagron-step-fetch"]
