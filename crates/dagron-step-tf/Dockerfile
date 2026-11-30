# dagron-step-tf — a saved Terraform/OpenTofu plan's `show -json` reduced to
# the graph of what it changes, which the console draws at the approval gate.
# Context is the module root (matches the other OSS images):
#   podman build -t dagron-step-tf -f crates/dagron-step-tf/Dockerfile .
#
# No terraform and no tofu in it: the plan is made by the task's own binary, in
# the task's own image, with its providers and credentials. Copy this one in:
#   COPY --from=mancube/dagron-step-tf:0.12 \
#        /usr/local/bin/dagron-step-tf /usr/local/bin/dagron-step-tf
FROM rust:1.94-slim-bookworm AS builder
WORKDIR /app/crates/dagron-step-tf
COPY crates/dagron-logging /app/crates/dagron-logging
COPY crates/dagron-step-tf/Cargo.toml ./Cargo.toml
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && : > src/lib.rs \
    && cargo build --release --bin dagron-step-tf
COPY crates/dagron-step-tf/src ./src
# The release this is built for, which the binary answers `--version` with. A
# release's build passes it, and any other build says `dev`. Declared here,
# just before the build, so that the layers above are reused across versions.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN touch src/main.rs src/lib.rs && cargo build --release --bin dagron-step-tf

# ── Runtime: distroless/cc (glibc, no shell / package manager) ──────────────────
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /app/crates/dagron-step-tf/target/release/dagron-step-tf \
     /usr/local/bin/dagron-step-tf
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv. dagron's Docker
# executor keeps an image's entrypoint and appends the command to it, while
# Kubernetes and the local executor run the command as it is; with an
# entrypoint here the documented `command: ["dagron-step-tf", ...]` would reach the
# binary with its own name as its first argument, on Docker alone. The binary
# is the default command instead, so a bare `docker run` still runs it.
# crates/dagron-executor/tests/step_images.rs holds every step image to this.
CMD ["/usr/local/bin/dagron-step-tf"]
