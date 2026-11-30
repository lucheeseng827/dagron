# dagron-step-fetch — copy a file drop into the landing location

The extract half of `extract → clean` for files a partner drops: a CSV on their
SFTP or FTPS server each night (or several), a report behind an HTTPS link. A
pipeline ships a spec, not a script: where the files are, how to prove who you
are, and the server's key or certificate. They land byte for byte where the
clean step (`dagron-step-csv`) reads them, written by the code it reads with
(`dagron-files`).

```yaml
  - name: fetch_orders
    step: file-fetch
    env:
      - { name: PARTNER_SFTP_KEY, value_from: { secret: PARTNER_SFTP_KEY } }
    with:
      source: "sftp://dagron@sftp.partner.example/outbox/orders_{{ ds }}.csv"
      auth: { private_key: PARTNER_SFTP_KEY }
      host_key: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIJdD7y3aLq454yWBdwLWbieU1ebz9/cu7/QEXn9OIeZJ
      output: "s3://lake/raw/partner/orders/ds={{ ds }}/orders.csv"
```

`step: file-fetch` (or `file-fetch@1`) is a step dagron knows: it supplies the
command and the image (this release's `mancube/dagron-step-fetch`, or the
operator's `DAGRON_STEP_FETCH_IMAGE`), and checks `with:` by the step's own
rules (`dagron-extract`) when the workflow is saved, synced or run: a source
with a password in it, a missing or malformed `host_key`, a private key where
`ca_cert` goes, a token where a variable's name goes, a wildcard landing on
one file, or a user or host that could reach `sftp` as an option is refused
before any task exists. `examples/etl/declarative/extract/partner_drop.yaml`
fetches and cleans one file over SFTP; `partner_batch.yaml` every file of a
day over FTPS.

## The spec

| Key | Meaning |
|---|---|
| `source` | **required**. `sftp://user@host[:port]/path`, `ftps://user@host[:port]/path` (FTP over TLS, explicit: port 21), or `https://…` (`http://…`). A `*` or `?` in an sftp or ftps path's last part fetches [every file it matches](#several-files). A password in the URL is refused: it goes in `auth`. Plain `ftp://` is refused: it sends the password in the clear |
| `auth` | SFTP, **required**: `{ private_key: VAR }` (the user's key, OpenSSH format, unencrypted: the secret store protects it) or `{ password: VAR }`. FTPS, **required**: `{ password: VAR }`. HTTPS: `{ bearer: VAR }` or `{ header: NAME, value_from: VAR }`. `VAR` names a variable the task is given from a dagron secret, in upper snake case; never the credential itself |
| `host_key` | SFTP, **required**: the server's public key as `ssh-keyscan -t ed25519 HOST` prints it after the host (`ssh-ed25519 AAAA…`; `ecdsa-sha2-nistp256/384/521`, `ssh-rsa`). Check its fingerprint (`ssh-keygen -lf`) with the partner, out of band. Not for FTPS or HTTPS, which their certificates verify |
| `ca_cert` | FTPS, HTTPS: the server's certificate, or its CA's, in PEM (one or more), [trusted instead of the system's roots](#ftps-and-certificates). For a partner with a self-signed certificate or a CA of its own. Check its fingerprint (`openssl x509 -noout -fingerprint -sha256`) with the partner, out of band. Public: a private key here is refused |
| `output` | **required**. Where the file lands: a path, or an `s3://`, `gs://`, `az://` or `file://` URL. Copied as it is: name it with the source's suffix (`.csv`, `.csv.gz`). Ending in `/` (sftp and ftps; required for a wildcard), where files land under their own names |
| `max_bytes` | the most the step lands, all its files together (default 10 GiB); past it the run fails and lands nothing |
| `max_files` | a wildcard source: the most files it may match (default 1000); past it the run fails and lands nothing |
| `timeout_secs` | each operation's deadline: a connection, and each read (default `30`). Not the whole run's: a server that answers slowly but within it keeps the fetch going, which the task's own `timeout_secs` bounds |
| `allow_plain_http` | `true` lets a credential go over plain `http://` to a host that is not loopback (default `false`) |

An unknown key is refused. A `{{ … }}` placeholder excuses only the field it
stands in, checked once it is filled. dagron fills one in as text: a number or
`true`/`false` is read from it, but a placeholder cannot be the whole of `auth`
or one of its keys (write the form out, `{ private_key: "{{ key_var }}" }`),
and is refused when the workflow is saved.

## Several files

A `*` (any run of characters) or `?` (one) in the last part of an sftp or ftps
path fetches every file beside it whose name it matches, as the clean step
reads a pattern input: `/outbox/orders_{{ ds }}_*.csv`. Only the name: a
wildcard in a directory is refused, and `[…]` is not one. A name starting with
`.` (an upload in progress, often) is matched only by a pattern that starts
with one, as `sftp` and a shell match. A directory the pattern matches is left
out over FTPS where the server lists with `MLSD`; elsewhere (SFTP, whose `get`
refuses one, and an FTPS server without `MLSD`) it fails the run, landing
nothing, rather than be passed over unsaid. HTTPS has no listing: it names one
file.

```yaml
    with:
      source: "ftps://dagron@ftp.partner.example/outbox/orders_{{ ds }}_*.csv"
      auth: { password: PARTNER_FTP_PASSWORD }
      output: "s3://lake/raw/partner/batch/ds={{ ds }}/"   # each file under its own name
      max_files: 50
```

`output` ends in `/`: each file lands under it by its own name. A day with no
file that matches fails the run (dagron's `max_attempts` retries it), as a
missing file does, rather than land nothing as if the partner had sent an
empty day; so do more matches than `max_files` (1000 unless said), and more
bytes in all than `max_bytes`. The clean step reads them back as one input
with the same wildcard (`input: s3://lake/raw/partner/batch/ds=…/orders_*.csv`).

**How they land.** Every file is fetched into the step's own directory before
any lands, so a source that fails (a dropped connection, a cap passed) lands
none. They then land one at a time, in name order, each whole. An output that
fails, or a stop, partway through leaves those landed before it, and the
failure names them; a retry lands them all again, under the same names. A
task that reads them runs only once the fetch has succeeded.

## SFTP

The step runs OpenSSH's own `sftp`, which the image carries: the reference
implementation, so whatever server a partner runs, it speaks it.

- **One host key is trusted, the pinned one.** The client is given a
  `known_hosts` holding only `host_key`, with `StrictHostKeyChecking=yes`, and
  no configuration but the step's (`-F /dev/null`): a server presenting any
  other key is refused before the credential is used ("Host key verification
  failed"). No key is trusted on first sight.
- **The credential stays out of sight.** A private key is written to a file
  only the step can read, in a directory of its own that is removed when the
  step ends. A password is answered through `SSH_ASKPASS` by the step itself,
  from the variable it is already in: never on a command line, never in a
  file.
- **Its own environment.** `sftp` runs with PATH (the system's directories,
  whatever the task's is), HOME and, for a password, the variable it is in:
  no other variable of the task reaches it.
- **The size is watched as it lands:** checked every 100 ms, and the transfer
  stopped soon after it passes `max_bytes`. Nothing past `max_bytes` ever lands
  at the output.
- **Room for the files.** The files are fetched into the step's own directory
  under `TMPDIR` (`/tmp` unless set), then copied to the output: give the task
  scratch space for them (a Kubernetes `emptyDir` sized for `max_bytes`, a
  tmpfs's memory), or point `TMPDIR` where there is room, and keep `max_bytes`
  within it. FTPS stages the same way.

A `source`'s user and host reach `sftp` as an argument, so both are held to
letters, digits and a few marks, and neither may start with `-`.

## FTPS and certificates

FTPS is FTP over TLS, explicit: the step connects (port 21 unless the source
says), asks for TLS (`AUTH TLS`), checks the server's certificate, and only
then logs in, with `PROT P` so every file comes over TLS too. Passive, binary.
Implicit FTPS (TLS from the first byte, port 990) is not built. Plain `ftp://`
is refused.

- **A data connection goes where the control connection went.** Whatever
  address a server's `PASV` reply names, the step connects to the server it
  reached, at the port named: a server cannot point it elsewhere.
- **The TLS session is resumed on each data connection**, as servers that
  require it check (vsftpd's `require_ssl_reuse`, FileZilla Server's). Checked
  by hand against vsftpd with it on; the automated tests' server does not
  require it.
- **A wildcard** is matched against the directory's files (`MLSD`), or, on a
  server without `MLSD` (vsftpd), its names (`NLST`).

**`ca_cert`** (FTPS and HTTPS) is how a partner's own certificate is trusted.
Without it, the server's certificate must chain to the system's roots (the
image's `ca-certificates`), as for any public site. With it, the system's roots
are not used: the server must present a certificate `ca_cert` holds, or one a
certificate it holds signed. The first is how a self-signed certificate is
trusted: as it is, the way an SFTP server is by its pinned `host_key` (a
self-signed certificate made the usual way, `openssl req -x509`, calls itself a
CA, which a chain refuses at its end). Either way the server proves it holds
the certificate's key, in the TLS handshake. A pinned certificate is trusted
only within its dates (`notBefore` to `notAfter`): past them it is refused, and
the partner's new one is pinned in its place. Check the certificate's
fingerprint with the partner before pinning it:

```bash
openssl s_client -connect ftp.partner.example:21 -starttls ftp </dev/null 2>/dev/null | openssl x509 > partner.pem
openssl x509 -in partner.pem -noout -fingerprint -sha256   # compare with the partner, out of band
```

## What a run does

Fetches the files into the step's own directory (SFTP, FTPS) or streams the
file (HTTPS), then lands each at `output`, where it appears only once its last
byte is in: a local file is written beside its name and renamed into place, an
object is a multipart upload completed at the end. A failed or stopped run
(SIGTERM, how dagron cancels) leaves nothing, except one that stops partway
through landing several files ([above](#several-files)), and one whose
completion an object store fails: the store may have completed it all the same,
its answer lost, so the failure says whether that file landed is not known, and
to check it. A completion the store did refuse can leave the upload's parts
behind, billed until removed: give the lake's bucket a rule that removes
incomplete multipart uploads after a day (S3's and GCS's
`AbortIncompleteMultipartUpload`; Azure discards uncommitted blocks itself,
after 7 days). A file that is not there yet fails the run,
as does an HTTPS status other than 2xx (said without its body, which may echo
the request); dagron's `max_attempts` and `retry_delay_secs` retry it. One line
of JSON on stdout for a `when:` to gate on: `{"bytes":1024,"output":"…"}`, and
where files land under a prefix,
`{"bytes":2048,"count":2,"output":"…/","files":["orders_1.csv","orders_2.csv"]}`.

Exit codes: `2` for a spec or a configuration that cannot run (checked before
anything is asked of the source), `1` for the source or the output failing,
`128 + signal` when stopped.

## Configuration

| Variable | Meaning |
|---|---|
| `DAGRON_STEP_WITH` | a `step: file-fetch` task's `with:`, as JSON, which dagron fills; the two below are refused beside it |
| `FETCH_SPEC` | the spec, YAML, for an ordinary task — or `FETCH_SPEC_FILE`, a file holding it |
| the variable `auth` names | the credential, from a dagron secret |

## Features and image

Lean by default (local outputs). `object-store` lands files at `s3://`, `gs://`,
`az://` and `file://` URLs; the image is built with it. The image is Debian
slim with `openssh-client` and `ca-certificates`, not distroless as the other
step images are, because SFTP is OpenSSH's client; it runs as uid 65532, its
user. FTPS and HTTPS are the binary's own (rustls). OpenSSH looks its own user up, so an executor that runs the image as
another uid (OpenShift's arbitrary uids) needs an `/etc/passwd` entry for it;
the step says so when that is why SFTP failed. HTTPS needs none.

The SFTP tests start a real OpenSSH server on loopback (`sshd`, `sftp` and
`ssh-keygen` installed; skipped otherwise, unless
`DAGRON_STEP_FETCH_REQUIRE_SSHD` is set). The password test needs an account
with a password: `DAGRON_STEP_FETCH_PW_USER` and `DAGRON_STEP_FETCH_PW`. The
FTPS tests start a TLS FTP server on loopback that requires TLS on every
connection (`tests/ftpsd.py`: pyftpdlib and pyOpenSSL, in `python3` or the
interpreter `DAGRON_STEP_FETCH_PYTHON` names), and the HTTPS `ca_cert` test a
server of the standard library's (`tests/httpsd.py`); both need `openssl` for
their certificates, and are skipped without them unless
`DAGRON_STEP_FETCH_REQUIRE_FTPS` is set.
