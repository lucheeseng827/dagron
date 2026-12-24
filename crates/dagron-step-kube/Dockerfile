# dagron-step-kube — one operation of an action on Kubernetes (snapshot,
# check, plan, load-plan, drift-check, apply, verify, rollback, record), as an
# action workflow (`action:`) compiles it into `step: kube-action@1` tasks.
# The step catalogue runs every such task in this image, unless the operator
# names another (DAGRON_STEP_KUBE_IMAGE: a mirror, a pinned digest, a local
# build). It reaches the cluster as the task's ServiceAccount, one per class.
# Context is the module root (matches the other OSS images):
#   podman build -t dagron-step-kube -f crates/dagron-step-kube/Dockerfile .
#
# Unlike the other step images, built inside the module's workspace, with
# `--locked` against its Cargo.lock: an image that may cordon nodes and evict
# pods cluster-wide is built from exactly the versions CI tested, and a lock
# that does not hold them fails the build instead of resolving anew. The cost
# is that the whole workspace's sources are in the build stage, and no
# dependency layer is cached apart from the crate's own source.
#
# Both base images are pinned by digest (the multi-arch index's), for the same
# reason: a tag moves. Bump the digest with the tag, from
#   podman pull <image>:<tag> && podman manifest inspect <image>@sha256:<d>
# (the RepoDigest whose manifest is an index).
# rust:1.94-slim-bookworm
FROM docker.io/library/rust@sha256:cf9dd0ec73e75f827fe59123fff9dc65af1a1c8363c3c31ee8d7f8ad0b6a5fb2 AS builder
WORKDIR /app
RUN apt-get update -q && apt-get install -y -q --no-install-recommends \
      pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
# The release this is built for, which the binary answers `--version` with.
ARG APP_VERSION=dev
ENV APP_VERSION=$APP_VERSION
RUN cargo build --release --locked -p dagron-step-kube --bin dagron-step-kube

# ── Runtime: distroless/cc (glibc, no shell / package manager) ──────────────────
# gcr.io/distroless/cc-debian12:nonroot
FROM gcr.io/distroless/cc-debian12@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=builder /app/target/release/dagron-step-kube \
     /usr/local/bin/dagron-step-kube
USER 65532:65532
# No ENTRYPOINT: a task's `command` is the whole argv, on every executor, as
# for the other step images; the step catalogue's command is
# `dagron-step-kube`. crates/dagron-executor/tests/step_images.rs holds every
# step image to this.
CMD ["/usr/local/bin/dagron-step-kube"]
