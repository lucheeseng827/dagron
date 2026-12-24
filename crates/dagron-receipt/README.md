# dagron-receipt

The evidence of a `dagron-step-sql parity` check, when it is asked for some (`receipt: true`):
one JSON file with what was compared, the queries that the verdict and the keys come from, what
each side answered them, and the verdict. Anyone who has the file can check it with no database, and no
access to either table:

```bash
dagron-step-sql receipt receipt.json
```

- `Recorder` writes a receipt as a comparison goes, and writes none that would not check;
- `check` works out again, from the answers in a receipt, what should have been asked and
  what came out, and refuses one that says anything else;
- `sign` puts an Ed25519 signature in a file beside it, and checks one. cosign can too.

[`src/RECEIPT.md`](src/RECEIPT.md) is the format, and says what a good receipt does and does
not show.

## `src/` is a copy

As `dagron-digest`'s and `dagron-bisect`'s are: the source is kept in the row-digest spec's own
repository, where receipts are made on live engines too, and is copied here whole. Change it
there, not here: an edit made only in this directory is overwritten by the next copy, and a
check fails while the two differ.
