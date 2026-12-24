//! The row-digest spec, version 1.0.
//!
//! Two stores print the same value differently. Postgres prints `1.50`, BigQuery
//! `1.5`; a timestamp has as many spellings as there are warehouses. So a row is
//! never compared as a store prints it. This crate fixes one **canonical text** per
//! row and one **digest** of that text, and gives two ways to produce them:
//!
//! * [`sql`]: the expression a store evaluates itself, so only digests leave it;
//! * `native` (the `native` feature): the same digest computed in Rust, for rows a
//!   program already holds.
//!
//! Both must give the same number for the same row.
//!
//! ## The spec
//!
//! 1. **Family.** Each column's type is put in a [`Family`] by [`classify`]. A type
//!    outside the families (JSON, arrays, structs, binary, time of day, intervals) is
//!    refused, never cast to text and hoped for.
//! 2. **Comparison.** A column that two sides share is compared as one
//!    [`CompareAs`], chosen from the two families by [`compare_as`].
//! 3. **Canonical text**, per [`CompareAs`]:
//!
//!    | Compared as | Canonical text |
//!    |---|---|
//!    | scaled numeric | the value × 10^places, as an integer: `1.50` at 2 places is `150`. One with more places is rounded first, with a 5 going away from zero |
//!    | float | its shortest decimal form that reads back as the same float, rounded to the places compared at with a 5 going away from zero, then as a scaled numeric; `NaN`, `Infinity` or `-Infinity` |
//!    | boolean | `1` or `0` |
//!    | date | days since 1970-01-01 |
//!    | timestamp | microseconds since 1970-01-01 00:00:00 UTC; what is finer is dropped, towards the past |
//!    | text | the text itself |
//!
//!    Integers are the one textual form every store agrees on, which is why most
//!    rows of the table end in one.
//! 4. **Cell.** A value is written `length:text`, the length in characters, or `N`
//!    for NULL. No value can run into the next, and NULL is not the empty string
//!    (`0:`).
//! 5. **Row text.** The cells, concatenated, with the columns in the order of their names
//!    ([`folded`]: the letters A to Z in lower case, and nothing else changed), compared
//!    code point by code point. Position in the table plays no part.
//! 6. **Digest.** The first 15 hex digits of the MD5 of the row text, as an integer:
//!    60 bits, which fits a signed 64-bit integer on every store.
//! 7. **Checksum.** The row count, and the sum of the digests. A sum does not care
//!    what order rows come in, and unlike an XOR it counts a duplicated row twice.
//!
//! ## Where it is not exact, by design
//!
//! * A float is compared rounded to a number of places ([`DEFAULT_FLOAT_DIGITS`] unless
//!   told otherwise), and so is a numeric with no declared scale, unless the other side
//!   declares more. A change below that place is not seen.
//! * A float is rounded from its shortest decimal form, not from the value it stores:
//!   0.5000005 is stored just under the tie and rounds up, as its text does. Stores do
//!   not convert a float to a decimal the same way, and nearly always print the same
//!   shortest form, so this is what makes them agree. For the few large floats that Postgres
//!   or DuckDB prints otherwise, the SQL makes the form another way. Postgres and DuckDB are
//!   run; Redshift, Snowflake, BigQuery and Databricks still cast a float to a decimal
//!   directly and have not been run.
//! * That form can stop short of the number the float holds, when that has more than 15
//!   digits, so such a float does not always equal the same number in an exact column.
//! * On Postgres the shortest form is what a float's text is only while
//!   `extra_float_digits` is at least 1, its default since Postgres 12. In a session with
//!   less, a float it does not print in full is refused, and not given what could be a wrong
//!   "equal".
//! * An exact numeric is compared at the larger of the two scales, at most
//!   [`MAX_PLACES`].
//! * A timestamp with no time zone is read as UTC.
//! * A length is counted, and the row text hashed, in UTF-8, whatever encoding a Postgres
//!   database is in.
//!
//! ## Status
//!
//! Version 1.0. No canonical text, no order and no digest changes in any 1.x; a type that
//! 1.0 refuses may be given a text. Postgres and DuckDB are run against the reference; the
//! other stores' SQL is pinned as text and has never been run, and does not follow the spec
//! for a float yet: it casts one to a decimal directly.

#[cfg(feature = "native")]
pub mod native;
pub mod sql;

use std::fmt;

/// The version of the spec this crate implements. A digest is comparable with one made
/// under any version that starts with the same number.
pub const SPEC_VERSION: &str = "1.0";

/// How the digest is made, for a checksum to name. MD5 is here because every store has it
/// built in, not for security: at 60 bits no function would resist an attacker, and
/// nothing in the comparison relies on one. Another function would be another name here,
/// and a checksum made with one is never compared with one made with the other.
pub const DIGEST: &str = "md5-60";

/// The bits of the MD5 a digest keeps.
pub const DIGEST_BITS: u32 = 60;

/// The most decimal places a numeric is compared at. The canonical form is the
/// value × 10^places in a 38-digit decimal, so every place taken here is a digit of
/// integer part given up.
pub const MAX_PLACES: u32 = 18;

/// The places a float is compared at when the caller does not say.
pub const DEFAULT_FLOAT_DIGITS: u32 = 6;

/// A store's SQL dialect: the ones the spec has canonical forms for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Dialect {
    Postgres,
    Redshift,
    Snowflake,
    BigQuery,
    Databricks,
    DuckDb,
}

impl Dialect {
    pub const ALL: &'static [Dialect] = &[
        Dialect::Postgres,
        Dialect::Redshift,
        Dialect::Snowflake,
        Dialect::BigQuery,
        Dialect::Databricks,
        Dialect::DuckDb,
    ];

    /// The store's name in lower case: `postgres`.
    pub fn name(self) -> &'static str {
        match self {
            Dialect::Postgres => "postgres",
            Dialect::Redshift => "redshift",
            Dialect::Snowflake => "snowflake",
            Dialect::BigQuery => "bigquery",
            Dialect::Databricks => "databricks",
            Dialect::DuckDb => "duckdb",
        }
    }
}

/// How a column's values are compared, which decides its canonical text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Family {
    /// Integers and decimals. `None` is a scale the store does not declare.
    Exact {
        scale: Option<u32>,
    },
    Float,
    Boolean,
    Date,
    /// `zoned`: an instant (`timestamptz`, BigQuery `TIMESTAMP`) rather than a
    /// wall-clock reading. BigQuery needs to know which to convert.
    Timestamp {
        zoned: bool,
    },
    Text,
}

impl fmt::Display for Family {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Family::Exact { scale: Some(s) } => write!(f, "exact numeric (scale {s})"),
            Family::Exact { scale: None } => f.write_str("exact numeric (no declared scale)"),
            Family::Float => f.write_str("float"),
            Family::Boolean => f.write_str("boolean"),
            Family::Date => f.write_str("date"),
            Family::Timestamp { zoned: true } => f.write_str("timestamp (with a time zone)"),
            Family::Timestamp { zoned: false } => f.write_str("timestamp (with no time zone)"),
            Family::Text => f.write_str("text"),
        }
    }
}

/// A column's name as names are compared: the letters A to Z in lower case, and nothing
/// else changed. That is what Postgres makes of a name nobody quoted, and it is the same in
/// every version of Unicode. `É` and `é` are two names, as Postgres and DuckDB have them.
pub fn folded(name: &str) -> String {
    name.to_ascii_lowercase()
}

/// Put a store's type name in its family, or refuse it with `None`.
///
/// `data_type` is the name as the store's `information_schema` gives it, in any
/// case; `scale` is its `numeric_scale` when it has one. A name that carries its
/// parameters (`NUMERIC(10, 2)`) is read for them.
///
/// Only Postgres has a `numeric` with no scale. On Redshift, Snowflake and Databricks a
/// decimal that comes with none is refused: their catalogs always give one, so it was lost
/// on the way here, and a 0 in its place could call 1.25 and 1.5 one number.
pub fn classify(dialect: Dialect, data_type: &str, scale: Option<u32>) -> Option<Family> {
    let t = data_type.trim().to_ascii_lowercase();
    // An array is named by what it holds: `DECIMAL(18,3)[]`.
    if t.contains('[') {
        return None;
    }
    // A name without its parameters, which can be in the middle: `timestamp(3) with time zone`.
    let (before, rest) = t.split_once('(').unwrap_or((&t, ""));
    let after = rest.rsplit_once(')').map_or("", |(_, after)| after);
    let base = format!("{} {}", before.trim_end(), after.trim_start());
    // What a text is sorted by is no part of its type: `varchar(10) collate 'en-ci'`.
    let base = base.split(" collate ").next().unwrap_or(&base).trim_end();
    // `NUMERIC(10, 2)` has scale 2, and `NUMERIC(38)`, a precision alone, has scale 0
    // on every store. No parameters at all is no scale declared.
    let paren_scale = || {
        let (_, rest) = t.split_once('(')?;
        let given = rest.split(')').next().unwrap_or(rest);
        match given.split(',').nth(1) {
            Some(s) => s.trim().parse().ok().map(|s: i32| s.max(0) as u32),
            None => Some(0),
        }
    };
    // Postgres has negative scales, down to -1000, and none over 1000. Its
    // `information_schema` writes -2 as 2046.
    let scale = match (dialect, scale) {
        (Dialect::Postgres, Some(1001..)) => Some(0),
        _ => scale,
    };
    Some(match (dialect, base) {
        (
            _,
            "smallint" | "integer" | "int" | "bigint" | "tinyint" | "int2" | "int4" | "int8"
            | "int64",
        ) => Family::Exact { scale: Some(0) },
        // DuckDB gives the sum of an integer column as a HUGEINT, and reads the unsigned
        // integers of a Parquet file as what they are.
        (
            Dialect::DuckDb,
            "hugeint" | "uhugeint" | "ubigint" | "uinteger" | "usmallint" | "utinyint",
        ) => Family::Exact { scale: Some(0) },
        (Dialect::BigQuery, "numeric" | "decimal") => Family::Exact {
            scale: Some(scale.or_else(paren_scale).unwrap_or(9)),
        },
        (Dialect::BigQuery, "bignumeric") => Family::Exact {
            scale: Some(scale.or_else(paren_scale).unwrap_or(38)),
        },
        // `DECIMAL` alone is DuckDB's DECIMAL(18, 3).
        (Dialect::DuckDb, "numeric" | "decimal") => Family::Exact {
            scale: Some(scale.or_else(paren_scale).unwrap_or(3)),
        },
        (Dialect::Postgres, "numeric" | "decimal") => Family::Exact {
            scale: scale.or_else(paren_scale),
        },
        (_, "numeric" | "decimal" | "number") => Family::Exact {
            scale: Some(scale.or_else(paren_scale)?),
        },
        (_, "real" | "double precision" | "double" | "float" | "float4" | "float8" | "float64") => {
            Family::Float
        }
        (_, "boolean" | "bool") => Family::Boolean,
        (_, "date") => Family::Date,
        (Dialect::BigQuery, "timestamp") => Family::Timestamp { zoned: true },
        (Dialect::BigQuery, "datetime") => Family::Timestamp { zoned: false },
        // A Databricks TIMESTAMP is an instant; its wall-clock type is TIMESTAMP_NTZ.
        (Dialect::Databricks, "timestamp") => Family::Timestamp { zoned: true },
        (_, "timestamp with time zone" | "timestamptz" | "timestamp_tz" | "timestamp_ltz") => {
            Family::Timestamp { zoned: true }
        }
        (_, "timestamp without time zone" | "timestamp" | "timestamp_ntz")
        | (Dialect::DuckDb, "timestamp_s" | "timestamp_ms" | "timestamp_ns") => {
            Family::Timestamp { zoned: false }
        }
        (
            _,
            "text" | "character varying" | "varchar" | "character" | "char" | "string" | "bpchar"
            | "name" | "uuid" | "citext",
        ) => Family::Text,
        _ => return None,
    })
}

/// How a pair of columns, one per side, is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompareAs {
    /// × 10^places, as an integer. `round` when the value may carry more places than that (a
    /// float, or a numeric with no declared scale), for a reader to know that a change below
    /// the last place is not seen. It has no part in the digest: two checksums made at the
    /// same places compare, whether either was rounded or not.
    Scaled {
        places: u32,
        round: bool,
    },
    Boolean,
    Date,
    Timestamp,
    Text,
}

impl fmt::Display for CompareAs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompareAs::Scaled {
                places,
                round: false,
            } => write!(f, "exact at {places} place(s)"),
            CompareAs::Scaled {
                places,
                round: true,
            } => write!(f, "rounded to {places} place(s)"),
            CompareAs::Boolean => f.write_str("boolean"),
            CompareAs::Date => f.write_str("days since 1970-01-01"),
            CompareAs::Timestamp => f.write_str("microseconds since 1970-01-01 UTC"),
            CompareAs::Text => f.write_str("text"),
        }
    }
}

/// How a column that is `a` on one side and `b` on the other is compared, or `None`
/// when the two families cannot be compared honestly (a date against text).
///
/// `float_digits` is the places a float is rounded to, and the scale a numeric without a
/// declared one counts as having. So against a side that declares more places than that,
/// such a numeric is compared at those: it can hold them, where a float cannot be trusted
/// to. Neither goes over [`MAX_PLACES`].
pub fn compare_as(a: Family, b: Family, float_digits: u32) -> Option<CompareAs> {
    Some(match (a, b) {
        (Family::Exact { scale: a }, Family::Exact { scale: b }) => {
            let places = a.unwrap_or(float_digits).max(b.unwrap_or(float_digits));
            CompareAs::Scaled {
                places: places.min(MAX_PLACES),
                round: places > MAX_PLACES || a.is_none() || b.is_none(),
            }
        }
        (Family::Exact { .. } | Family::Float, Family::Exact { .. } | Family::Float) => {
            CompareAs::Scaled {
                places: float_digits.min(MAX_PLACES),
                round: true,
            }
        }
        (Family::Boolean, Family::Boolean) => CompareAs::Boolean,
        (Family::Date, Family::Date) => CompareAs::Date,
        (Family::Timestamp { .. }, Family::Timestamp { .. }) => CompareAs::Timestamp,
        (Family::Text, Family::Text) => CompareAs::Text,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_fall_into_families_or_are_refused() {
        use Dialect::*;
        assert_eq!(
            classify(Postgres, "integer", None),
            Some(Family::Exact { scale: Some(0) })
        );
        assert_eq!(
            classify(Postgres, "numeric", Some(2)),
            Some(Family::Exact { scale: Some(2) })
        );
        assert_eq!(
            classify(Postgres, "numeric", None),
            Some(Family::Exact { scale: None })
        );
        assert_eq!(
            classify(Snowflake, "NUMBER(10, 3)", None),
            Some(Family::Exact { scale: Some(3) })
        );
        assert_eq!(
            classify(BigQuery, "NUMERIC", None),
            Some(Family::Exact { scale: Some(9) })
        );
        assert_eq!(
            classify(BigQuery, "BIGNUMERIC", None),
            Some(Family::Exact { scale: Some(38) })
        );
        // A precision alone is scale 0, and a scale the store reports wins over a default.
        assert_eq!(
            classify(Postgres, "NUMERIC(38)", None),
            Some(Family::Exact { scale: Some(0) })
        );
        assert_eq!(
            classify(BigQuery, "NUMERIC(38)", None),
            Some(Family::Exact { scale: Some(0) })
        );
        // A negative scale is scale 0, as a name has it and as `information_schema` does:
        // 2046 for -2 and 1048 for -1000. 1000 is the most there is.
        for (name, scale, expected) in [
            ("numeric(5, -2)", None, 0),
            ("numeric", Some(2046), 0),
            ("numeric", Some(1048), 0),
            ("numeric", Some(1000), 1000),
        ] {
            assert_eq!(
                classify(Postgres, name, scale),
                Some(Family::Exact {
                    scale: Some(expected)
                }),
                "{name} {scale:?}"
            );
        }
        // Parameters can be in the middle of a name, and what is after them counts.
        for (name, zoned) in [
            ("timestamp(3) with time zone", true),
            ("timestamp (3) without time zone", false),
            ("timestamp(3)", false),
            ("timestamptz(3)", true),
        ] {
            let family = Some(Family::Timestamp { zoned });
            assert_eq!(classify(Postgres, name, None), family, "{name}");
        }
        // What a text is sorted by says nothing of what it is.
        for name in [
            "VARCHAR(10) COLLATE 'en-ci'",
            "varchar collate \"de-x-icu\"",
        ] {
            assert_eq!(
                classify(Snowflake, name, None),
                Some(Family::Text),
                "{name}"
            );
        }
        assert_eq!(classify(Postgres, "time(3) with time zone", None), None);
        assert_eq!(classify(DuckDb, "DECIMAL(9,2) MAP", None), None);
        assert_eq!(
            classify(BigQuery, "NUMERIC", Some(2)),
            Some(Family::Exact { scale: Some(2) })
        );
        assert_eq!(
            classify(BigQuery, "BIGNUMERIC(40, 5)", None),
            Some(Family::Exact { scale: Some(5) })
        );
        assert_eq!(classify(Databricks, "double", None), Some(Family::Float));
        assert_eq!(classify(Redshift, "boolean", None), Some(Family::Boolean));
        assert_eq!(
            classify(BigQuery, "TIMESTAMP", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(BigQuery, "DATETIME", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(
            classify(Postgres, "timestamp", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(
            classify(Snowflake, "TIMESTAMP_TZ", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(Databricks, "TIMESTAMP", None),
            Some(Family::Timestamp { zoned: true })
        );
        assert_eq!(
            classify(Databricks, "TIMESTAMP_NTZ", None),
            Some(Family::Timestamp { zoned: false })
        );
        assert_eq!(classify(Postgres, "uuid", None), Some(Family::Text));
        for (name, family) in [
            ("HUGEINT", Family::Exact { scale: Some(0) }),
            ("UBIGINT", Family::Exact { scale: Some(0) }),
            ("TIMESTAMP_NS", Family::Timestamp { zoned: false }),
        ] {
            assert_eq!(classify(DuckDb, name, None), Some(family), "{name}");
            assert_eq!(classify(Postgres, name, None), None, "{name}");
        }
        for refused in [
            "jsonb",
            "ARRAY",
            "bytea",
            "time",
            "interval",
            "STRUCT<a INT64>",
        ] {
            assert_eq!(classify(Postgres, refused, None), None, "{refused}");
        }
        // DuckDB's `information_schema` and Postgres's `format_type` name an array so.
        for (dialect, array) in [
            (DuckDb, "DECIMAL(18,3)[]"),
            (DuckDb, "DECIMAL(18,3)[3]"),
            (DuckDb, "INTEGER[][]"),
            (Postgres, "character varying(10)[]"),
        ] {
            assert_eq!(classify(dialect, array, None), None, "{array}");
        }
        assert_eq!(
            classify(DuckDb, "DECIMAL", None),
            Some(Family::Exact { scale: Some(3) })
        );
        for (dialect, lost) in [
            (Snowflake, "NUMBER"),
            (Redshift, "numeric"),
            (Databricks, "DECIMAL"),
        ] {
            assert_eq!(classify(dialect, lost, None), None, "{dialect:?} {lost}");
            assert_eq!(
                classify(dialect, lost, Some(2)),
                Some(Family::Exact { scale: Some(2) })
            );
        }
    }

    #[test]
    fn a_name_is_folded_from_a_to_z_and_no_further() {
        assert_eq!(folded("Order_ID"), "order_id");
        assert_eq!(folded("ÉTÉ İ Σ \u{212a}"), "ÉtÉ İ Σ \u{212a}");
    }

    #[test]
    fn a_pair_of_families_has_one_comparison_or_none() {
        let exact = |s| Family::Exact { scale: s };
        assert_eq!(
            compare_as(exact(Some(2)), exact(Some(4)), 6),
            Some(CompareAs::Scaled {
                places: 4,
                round: false
            })
        );
        assert_eq!(
            compare_as(exact(Some(38)), exact(Some(9)), 6),
            Some(CompareAs::Scaled {
                places: MAX_PLACES,
                round: true
            })
        );
        assert_eq!(
            compare_as(exact(None), exact(Some(2)), 6),
            Some(CompareAs::Scaled {
                places: 6,
                round: true
            })
        );
        // Where a side declares more places than a float is given, both can hold them.
        for (declared, digits, places) in
            [(9, 6, 9), (2, 6, 6), (38, 6, 18), (4, 2, 4), (9, 40, 18)]
        {
            let rounded = Some(CompareAs::Scaled {
                places,
                round: true,
            });
            assert_eq!(
                compare_as(exact(None), exact(Some(declared)), digits),
                rounded
            );
            assert_eq!(
                compare_as(exact(Some(declared)), exact(None), digits),
                rounded
            );
        }
        assert_eq!(
            compare_as(Family::Float, exact(Some(9)), 6),
            Some(CompareAs::Scaled {
                places: 6,
                round: true
            })
        );
        assert_eq!(
            compare_as(Family::Float, exact(Some(2)), 40),
            Some(CompareAs::Scaled {
                places: 18,
                round: true
            })
        );
        assert_eq!(
            compare_as(
                Family::Timestamp { zoned: true },
                Family::Timestamp { zoned: false },
                6
            ),
            Some(CompareAs::Timestamp)
        );
        assert_eq!(compare_as(Family::Date, Family::Text, 6), None);
        assert_eq!(compare_as(Family::Boolean, exact(Some(0)), 6), None);
    }
}
