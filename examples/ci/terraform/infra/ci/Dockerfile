# The image the pipelines' jobs run in: OpenTofu, dagron-step-tf, and what
# infra/ci/*.sh call (git, jq, openssl, curl). Build it, push it to your
# registry, and name it in .dagron/ci/*.yaml (`docker_image:`).
#   podman build -t registry.example.com/platform/tofu-runner:1 -f infra/ci/Dockerfile .
#
# This image holds the deploy's secrets while it runs: what goes into it is
# checked. OpenTofu's archive against the release's SHA256SUMS; pin the two
# dagron images below by digest (`…:0.12@sha256:…`) once you have pulled them.
FROM docker.io/library/debian:bookworm-slim
ARG TOFU_VERSION=1.13.9
# amd64 or arm64: set by `podman build --platform` / buildx, amd64 otherwise.
ARG TARGETARCH=amd64
RUN apt-get update -q && apt-get install -y -q --no-install-recommends \
      ca-certificates curl git jq openssl unzip \
    && cd /tmp \
    && zip="tofu_${TOFU_VERSION}_linux_${TARGETARCH}.zip" \
    && base="https://github.com/opentofu/opentofu/releases/download/v${TOFU_VERSION}" \
    && curl -fsSLO "$base/$zip" \
    && curl -fsSLo SHA256SUMS "$base/tofu_${TOFU_VERSION}_SHA256SUMS" \
    && grep " $zip\$" SHA256SUMS | sha256sum -c - \
    && unzip -q "$zip" tofu -d /usr/local/bin && rm "$zip" SHA256SUMS \
    && apt-get purge -y unzip && rm -rf /var/lib/apt/lists/*
COPY --from=docker.io/mancube/dagron-step-tf:0.12 /usr/local/bin/dagron-step-tf /usr/local/bin/dagron-step-tf
# dagron-ci-exec runs the steps, and reads their reports and summaries.
COPY --from=docker.io/mancube/dagron-ci-exec:0.12 /usr/local/bin/dagron-ci-exec /dagron/bin/dagron-ci-exec
USER 65532:65532
