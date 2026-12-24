# dagron-bisect

How `dagron-step-sql parity` finds the keys that differ between two relations when it is
told their key (`PARITY_KEY`): it cuts the range of the keys into segments, has each
store sum the row digests of each segment, and follows the segments whose sums differ
until few enough rows are left to list by key and digest. No row is read, only keys and
digests.

- `Walk`: what to ask both stores next, given what they answered. It does no I/O: the
  caller runs the queries on the connections it has;
- `sql::Relation`: a question as SQL, for the stores `dagron-digest` speaks;
- `Report`: the keys missing, extra and changed, and whether they are all of them.

## `src/` is a copy

As `dagron-digest`'s is: the source is kept, and run against live engines, in the
row-digest spec's own repository, and is copied here whole. Change it there, not here: an
edit made only in this directory is overwritten by the next copy, and a check fails while
the two differ.
