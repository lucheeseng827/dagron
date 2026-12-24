# The receipt, version 0.1-draft

A receipt is the evidence of one comparison of two tables: what was compared, every query that
ran on each side, what each side answered, and the verdict. It is one JSON file, and it can be
checked with no database and no access to either table.

**This is a draft.** The format can still change, and a check takes receipts of its own version
only. Keep the version of the program that made a receipt for as long as you keep the receipt.

The crate's own check exits with 0 when the receipt is good, 2 when it is not, and 1 when that could
not be said. **A good receipt of two tables that differ is a good receipt**: read what it prints, not
only how it exits.

## What a check holds

Everything that follows from something else in the file is worked out again, and a receipt that
says otherwise is refused:

| In the receipt | Is held to |
|---|---|
| a column's `family`, and its `scale` or `zoned` | what the row-digest spec takes its `type` for. The `scale` of a type whose name has none is the host's word |
| how a pair of columns was compared | the spec's rule for the families of the two |
| the `alias` | letters, digits and underscores, because it stands in the SQL without quotes |
| the SQL of every step, on both sides | the text that these columns, this key and this question give |
| every question after the first | what the walk asks next, given the answers before it |
| each answer | what a table can give: no checksum without rows, none larger than its rows can have, a first key before the last |
| every key that was listed | the one way to write a key of such columns, and the ranges that were asked for |
| the verdict | the two answers of the first step: row counts, checksums, and where the keys begin and end |
| the keys missing, extra, different and repeated, and what was left out | the answers |
| `moved` | whether each answer adds up, range by range, to the one it went into, and whether that side's keys begin and end where the first answer said |
| the file | the one way to write each thing: an array where an object belongs is refused, and so is a `null` for what is not there |

So a receipt cannot say "equal" over answers that are not, leave a column out of a query, skip a
range that differed, or keep quiet about answers that do not add up.

## What a good receipt does not say

- **That a store gave these answers.** Whoever writes the file can write answers that add up. A
  [signature](#the-signature) says who stands behind it, and that nobody changed it since.
  Whoever can read the tables can also run the queries in the receipt again.
- **That these are the tables you mean.** Read `from`, `store` and above all `where`: rows that
  it leaves out were not compared. `from` can be a query, which can leave out as much.
- **That there are no other columns.** Only those in `columns` were compared. A host that leaves
  some out names them in `left_out`, and nothing holds it to that.
- **What a type does not say.** Postgres's `numeric` has no scale of its own, and some catalogs
  give the scale of any decimal beside its type and not in it (`NUMERIC`, and then 2). There the
  `scale` is the host's word, and digits past it were rounded.
- **What the columns of a query are.** `columns_of` names a table whose columns were taken for
  those of `from`. If `from` has a column more, or a decimal with more places, nothing here says so.
- **That a rounded column is the same past the places compared.** `compared` says how each was.
- **That the tables were ever equal at one moment**, or are now. The two are read at about the
  same time, and by a walk more than once. `moved` and `vanished` say that one was seen to
  change. A row written in a range that had already read equal is not seen: compare snapshots
  where that matters.
- **More than 60 bits can.** Two tables that differ have the same checksum by accident about once
  in 10^18, and whoever can write to one can make it so on purpose.

Nothing holds what the host only says: `tool`, `job`, `started`, `finished`, `left_out`, a side's
`version`, `store` and `columns_of`, a column's `type` where another is of the same family (but for
a `NaN` in a key, which only some types have), and its `scale` where the type has none. `limits`
are held only to the questions they lead to, and where a side's keys begin and end only to the
answers after the first, when there are any.

## The document

One JSON object. **Every count, checksum, digest and position is a string** of decimal digits,
because a checksum is wider than many readers' numbers. A field that is not here is refused, and
so is one that is there twice. Fields marked with a star are absent when there is nothing to say.

| Field | |
|---|---|
| `receipt` | the version of this format: `0.1-draft` |
| `spec`, `digest` | the version of the row-digest spec, and how it makes a digest: `1.0`, `md5-60`. No digest changes in any 1.x, so a check takes any of them |
| `tool` | the program that compared, and its version |
| `job`* | what the host calls the work this was part of: `run`*, `task`*, `attempt`* |
| `started`, `finished` | by the host's clock, in RFC 3339 |
| `source`, `target` | the two sides, below |
| `columns` | every column compared, in pairs: `source`, `target` and `compared`, below |
| `left_out`* | the names of columns that a side has and that were not compared |
| `float_digits` | the places a float is compared at |
| `key` | the names of the columns that name a row, or `[]` |
| `limits` | how far the walk was let go: `fanout`, `list_rows`, `follow` |
| `steps` | every question in the order asked, below |
| `verdict` | `equal` or `different` |
| `found`* | what the walk found, below. Absent when there was none: no key, rows whose key is NULL, or keys further apart than positions can be counted |

**A side** has its `engine` (`postgres`, `redshift`, `snowflake`, `bigquery`, `databricks` or
`duckdb`), what the store says its `version`* is, a `store`* (which database, in the host's
words), and what its SQL reads: `from`, the `alias` that gives, and `where`*. An alias has up to
63 letters, digits and underscores, and begins with no digit. `columns_of`* is the table that the
columns' names and types were read from, when it is not the one in `from`.

**A column** of one side has the `name` and `type` the store gives it, and the spec's `family` for
that type: `exact`, with its `scale` when one is declared, `float`, `boolean`, `date`,
`timestamp`, with `zoned`, or `text`. `compared` is `exact at N places`, `rounded to N places`,
`boolean`, `days`, `microseconds` or `text`.

**A step** has an `ask`, and for `source` and `target` the `sql` that ran and the `rows` it gave.
A row is the query's columns in its order, each as text, or `null`. An `ask` is one of:

| `ask` | Asks for | Rows |
|---|---|---|
| `"tally"` | the whole table, when there is no key | one: `row_count`, `checksum` |
| `"extent"` | the whole table, and where its keys begin and end | one: `row_count`, `placed`, `first_position`, `last_position`, `checksum` |
| `{"segments": {"origin", "width", "spans"}}` | the rows of these spans, in segments of `width` positions counted from `origin` | one a segment that has rows: `segment` (its first position), `row_count`, `checksum` |
| `{"rows": [[first, last], …]}` | every row of these spans | one a row: `row_key`, `digest` |

A position is the key itself when it is one whole number, and otherwise the digest of the key.

**`found`** has the keys that are `missing` from the target, `extra` on it, that `differ`, and that
are `repeated`: several rows have such a key, and the sides' are not the same. A key is its
canonical text, `length:text` for each of its columns and `N` for a NULL. Then what qualifies them:

| Field | |
|---|---|
| `left` | `ranges` that differ and were not followed, with the `source_rows` and `target_rows` in them |
| `vanished` | how many ranges differed on one read and not on the next |
| `moved` | whether an answer did not add up to the one it went into |
| `finished` | whether the walk had asked all it had to. One that was stopped has not |

The keys are all there are when `left.ranges` and `vanished` are `0`, `moved` is `false`,
`finished` is `true`, and nothing wrote to the tables meanwhile.

## The signature

A signature is a second file, because the receipt holds SQL and the keys of rows, and may have to
stay where the tables are. The signature has neither, and can go where the receipt cannot. It does
name the tables and their columns.

It is a [DSSE](https://github.com/secure-systems-lab/dsse) envelope with the `payloadType`
`application/vnd.in-toto+json`, signed with Ed25519. Its payload is an
[in-toto statement](https://github.com/in-toto/attestation/tree/main/spec/v1):

- its one `subject` is the receipt, by the SHA-256 of the file's bytes;
- its `predicateType` is `urn:uuid:e955c695-eae8-425a-ac43-dccd94c43987`;
- its `predicate` is what a program needs to act on: `receipt`, `spec`, `digest`, `verdict`,
  `columns` (how each was compared, by its name on the source), `left_out`*, `tool`, `job`*,
  `started`, `finished`, and for `source` and `target` the `engine`, `version`*, `store`*,
  `from`*, `all_rows`, `rows` and `sum`.

`from` is there when it is a table by its name, with an alias or without. A query can have values
in it, so then it is absent, as it is when there is a `columns_of`. So is a name that can be many
files, or the address of one with a token: on DuckDB and Databricks, one with a `/`, `:`, `*`, `?`,
`[` or `\` in it. So is one that can be some of a table, or many: on BigQuery, one with a `*`, `\`
or `$` in it, and anywhere `ONLY t`. `all_rows` is `false` with no `from`, and with a `where`.
**"equal" is about those columns and those rows**: a program that acts on it should look at
`columns` and `all_rows` too.

To check one:

1. The envelope has at most 1 MiB and 16 signatures, so that a file from anybody is soon refused.
   A key that you trust has signed it. Until that is known, nothing in the payload is read.
   `keyid` helps to find the key and proves nothing: it is the key's fingerprint, as OpenSSH
   prints it.
2. No object in the payload has a name twice. The statement and the predicate are of the types
   above, and a subject has the SHA-256 of the receipt's bytes. Another type can be that of a
   later version, so it is not said to be bad, but that it could not be checked.
3. The receipt is good by itself.
4. The predicate says of it what it says itself.

Whoever has only the signature can do the first two, and then knows who says what about a receipt
that they have not seen.

Tools for in-toto attestations can do them too. With `jq` and
[cosign](https://github.com/sigstore/cosign) 3.1.7:

```bash
jq '{mediaType: "application/vnd.dev.sigstore.bundle.v0.3+json",
     verificationMaterial: {publicKey: {hint: .signatures[0].keyid}}, dsseEnvelope: .}' \
  receipt.sig.json > receipt.bundle.json
cosign verify-blob-attestation --key receipt.pub.pem --bundle receipt.bundle.json \
  --type urn:uuid:e955c695-eae8-425a-ac43-dccd94c43987 --rekor-threshold=0 receipt.json
```

The last option says that the signature is in no public log, which it is not.

A key pair, with OpenSSL:

```bash
openssl genpkey -algorithm ed25519 -out receipt.key.pem
openssl pkey -in receipt.key.pem -pubout -out receipt.pub.pem
```

## Keeping receipts

**Keep four things for as long as one matters:** the receipt, its signature, the public key, and the
version of the program that checks it, since this format is a draft. The bytes have to stay as they
are: a receipt that was written out again by another JSON program is no longer the one that was signed.

**To change keys,** sign with the new one from a day on, and check with both for as long as old
receipts matter: a check takes several public keys, and says which one signed. Keep an old public
key; its private key can be destroyed.

**A key that has leaked** cannot be told from its owner, so stop trusting it, and what it signed. The
times in a receipt are no help, since whoever has the key writes them. What helps is a copy of the
receipt or of its signature that is known to be from before: in storage that writes once and has the
date itself, or with somebody else.

**A receipt that is gone tells nobody.** A folder of good receipts can have had another in it. So keep
a list of what a run made, with each file's SHA-256, where whoever can delete a receipt cannot change
it.

**How long** is for whoever owns the tables to say. A receipt has the keys of rows in it, so where such
a key has to be deleted, so has the receipt, and the report that was made with it. Its signature has none,
and still says who found what of which columns, and the checksums; that alone can be kept, in a folder of
its own, and then nobody can check the verdict again.
