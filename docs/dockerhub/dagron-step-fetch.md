# dagron file-fetch step (`mancube/dagron-step-fetch`)

**A dagron task that copies a partner's file drop (SFTP, FTPS, HTTPS) into the landing location, byte for byte, each file whole: one file, or every file a wildcard matches. One image for every file drop: a pipeline ships a spec, not a script.**

- **Image:** `mancube/dagron-step-fetch` — a Rust binary on **Debian slim** with OpenSSH's `sftp` (the reference SFTP client), runs as **uid 65532**.
- **Arch:** `linux/amd64`, `linux/arm64`
- **Runtime:** fetches one file, lands it and exits · **no ports**
- **Website:** dagron.dev · **Source / full docs:** github.com/lucheeseng827/dagron (`crates/dagron-step-fetch`) · Apache-2.0

## Where it fits

This image is one of the steps inside a task: it brings a partner's files over SFTP, FTPS or HTTPS to where the next task reads them.

![Where each dagron image runs. Browsers and scripts use dagron-api. An AI agent drives it through dagron-mcp. dagron-ci turns a Git forge's events into runs through dagron-api and reports statuses back; dagron-gitops syncs workflow files from Git into Postgres. dagron-api and dagron-engine share that Postgres. The engine runs each task as a subprocess, container or pod, and dagron-runner takes tasks for other machines by dialling dagron-api. Inside tasks, dagron-ci-exec runs a CI job's steps and the dagron-step images do one job each: sql, spark, mcp, http, fetch, csv and tf.](https://mancube.net/assets/dockerhub/dagron-images.svg)

## Use it

As a step dagron knows, `step: file-fetch`: dagron supplies this image and the command, and checks `with:` when the workflow is saved. The credential comes from a dagron secret; the server's key is pinned:

```yaml
- name: fetch_orders
  step: file-fetch
  env:
    - { name: PARTNER_SFTP_KEY, value_from: { secret: PARTNER_SFTP_KEY } }
  with:
    source: "sftp://dagron@sftp.partner.example/outbox/orders_{{ ds }}.csv"
    auth: { private_key: PARTNER_SFTP_KEY }        # or { password: VAR }
    # Before pinning: check this key's fingerprint (ssh-keygen -lf) with the
    # partner, out of band. ssh-keyscan alone does not prove whose key it is.
    host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAA…  # ssh-keyscan -t ed25519 HOST
    output: "s3://lake/raw/partner/orders/ds={{ ds }}/orders.csv"
```

An FTPS source is `source: ftps://user@host/path` with `auth: { password: VAR }`; an HTTPS one `source: https://…`, with `auth: { bearer: VAR }` or `{ header: NAME, value_from: VAR }` where it needs one. A partner's self-signed certificate, or its own CA's, is pinned with `ca_cert` (PEM; its fingerprint checked with the partner). Several files a day: a `*` in an sftp or ftps path's name fetches every match, landing under an `output` ending in `/`:

```yaml
  with:
    source: "ftps://dagron@ftp.partner.example/outbox/orders_{{ ds }}_*.csv"
    auth: { password: PARTNER_FTP_PASSWORD }
    output: "s3://lake/raw/partner/batch/ds={{ ds }}/"
    max_files: 50
```

Then clean what landed with `mancube/dagron-step-csv`, which reads the same wildcard as one input.

## What it does

- **One host key trusted:** SFTP runs with a `known_hosts` holding only the pinned key and `StrictHostKeyChecking=yes`; a server presenting another is refused before the credential is used.
- **FTPS, explicit:** `AUTH TLS` and the certificate checked before the login, `PROT P` on every data connection, which goes to the server the control connection reached and resumes its TLS session (as vsftpd's `require_ssl_reuse` checks; checked by hand against vsftpd). Plain `ftp://` is refused.
- **Credentials out of sight:** a private key in a file only the step reads, removed when it ends; a password answered through `SSH_ASKPASS`, never on a command line.
- **Byte for byte, each whole:** a file, or an object's multipart upload, appears only once its last byte is in, up to `max_bytes` for them all. Every file is fetched before any lands, so a source that fails lands none.
- **Gate on it:** one line of JSON on stdout, `{"bytes":1024,"output":"…"}` (with `"count"` and `"files"` under a prefix).

Outputs: a path, or `s3://`, `gs://`, `az://`, `file://`. SFTP and FTPS fetch into `TMPDIR` (`/tmp`) first: give the task scratch space for `max_bytes`. Run the image as its user (uid 65532): OpenSSH needs its uid in `/etc/passwd`. Not built: implicit FTPS (port 990). Full reference: `crates/dagron-step-fetch/README.md`.
