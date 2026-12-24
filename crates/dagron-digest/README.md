# dagron-digest

The row-digest spec `dagron-step-sql parity` compares by: one canonical text and one
60-bit digest per row, the same on every store, so two relations can be compared by
moving digests and never rows.

- the crate root: a store's type name to its `Family`, and how two families are
  compared (`classify`, `compare_as`);
- `sql`: the expressions a store evaluates itself (`canonical`, `cell`, `row_text`,
  `row_digest`), for Postgres, Redshift, Snowflake, BigQuery, Databricks and DuckDB;
- `native` (feature `native`, off by default): the same digest computed in Rust.

The spec itself, with what it refuses and where it is inexact by design, is the crate's
top-level documentation (`src/lib.rs`).

## `src/` is a copy

The source is kept in step with the spec's own repository, where it is run against live
engines, and is copied here whole. Change it there, not here: an edit made only in this
directory is overwritten by the next copy, and a check fails while the two differ.
