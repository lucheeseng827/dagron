//! A walk's questions as SQL, for a store to answer from its own rows.
//!
//! Each query returns text in every column, in the order [`crate::Answer::read`]
//! takes, because a sum of digests is wider than some clients can decode.

use std::collections::{BTreeMap, BTreeSet};

use row_digest_spec::sql::{
    canonical, cell, quoted, row_digest, row_text, text_type, wide_decimal,
};
use row_digest_spec::{folded, CompareAs, Dialect, Family};

use crate::{Ask, Segments, Span};

/// The position of a row, as an expression over [`Relation::from`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Position {
    /// An integer key column: `t."id"`. A segment is then a range of the column, which
    /// a store can answer from an index, or skip files by.
    Integer(String),
    /// The digest of the key, for a key of any other type or of several columns: the
    /// spec's row digest over the key's cells. Every question then reads every row.
    Digest(String),
}

impl Position {
    fn expression(&self) -> &str {
        match self {
            Position::Integer(e) | Position::Digest(e) => e,
        }
    }
}

/// One side of the comparison: which rows, and what of each is read.
///
/// The expressions are the row-digest spec's (`row_digest_spec::sql`), written over
/// the alias `from` gives the relation. Nothing here is escaped or checked: a caller
/// builds them from names it has quoted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub dialect: Dialect,
    /// What `FROM` names: `sales.orders AS t`.
    pub from: String,
    /// The rows compared, as a predicate in the store's own SQL. `None` is all.
    pub predicate: Option<String>,
    pub position: Position,
    /// The key's canonical text: the row text of its cells.
    pub key: String,
    /// The row's digest, over every column compared **and the key**. Without the key in
    /// it, two rows of one segment that swapped their values would sum the same.
    pub digest: String,
}

/// A column both sides have, as one side has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Column<'a> {
    /// As the store keeps it. One that holds a quote of the store's own kind is refused.
    pub name: &'a str,
    /// The column's own family, on this side.
    pub family: Family,
    /// How the two sides' columns are compared: the same on both.
    pub compare: CompareAs,
}

impl Relation {
    /// One side, from the columns compared and which of them are the key.
    ///
    /// `alias` is the name `from` gives the relation: letters, digits and underscores, since
    /// it stands in the SQL as it is. `key` names columns ignoring case, as the two sides'
    /// columns are paired. The other side must be given the same columns, by name, and the
    /// same key: the rows' digests are then of the same texts, and the positions of the same
    /// kind.
    ///
    /// `Err` names what cannot be compared honestly: a key column that is not one of
    /// `columns` or is there twice, an empty key, an alias that is more than a name, a name
    /// that its store's quotes do not hold, or two columns whose names differ only in case,
    /// which the other side could pair either way.
    pub fn over(
        dialect: Dialect,
        from: &str,
        alias: &str,
        predicate: Option<&str>,
        columns: &[Column<'_>],
        key: &[&str],
    ) -> Result<Relation, String> {
        let cells = cells(dialect, alias, columns)?;
        let named: BTreeMap<String, &Column<'_>> =
            columns.iter().map(|c| (folded(c.name), c)).collect();
        let mut keys: Vec<&Column<'_>> = Vec::new();
        let mut seen = BTreeSet::new();
        for k in key {
            let name = folded(k);
            let column = named
                .get(&name)
                .ok_or_else(|| format!("the key column `{k}` is not one that is compared"))?;
            if !seen.insert(name) {
                return Err(format!("the key names `{k}` twice"));
            }
            keys.push(column);
        }
        if keys.is_empty() {
            return Err("a key names at least one column".into());
        }
        let key: Vec<String> = keys
            .iter()
            .map(|c| cells[&folded(c.name)].clone())
            .collect();
        let key = row_text(dialect, &key);
        let position = match keys.as_slice() {
            // Whole numbers on both sides, whatever their widths.
            [one]
                if one.compare
                    == (CompareAs::Scaled {
                        places: 0,
                        round: false,
                    }) =>
            {
                Position::Integer(format!("{alias}.{}", quoted(dialect, one.name)))
            }
            _ => Position::Digest(row_digest(dialect, &key)),
        };
        Ok(Relation {
            dialect,
            from: from.to_string(),
            predicate: predicate.map(str::to_string),
            position,
            key,
            digest: whole(dialect, cells),
        })
    }

    /// The query that answers `ask` on this side.
    pub fn render(&self, ask: &Ask) -> String {
        match ask {
            Ask::Extent => self.extent(),
            Ask::Segments(s) => self.segments(s),
            Ask::Rows(spans) => self.rows(spans),
        }
    }

    fn extent(&self) -> String {
        let (t, w) = (text_type(self.dialect), wide_decimal(self.dialect));
        format!(
            "SELECT CAST(COUNT(*) AS {t}) AS row_count, CAST(COUNT(p) AS {t}) AS placed, \
             CAST(MIN(p) AS {t}) AS first_position, CAST(MAX(p) AS {t}) AS last_position, \
             CAST(COALESCE(SUM(CAST(h AS {w})), 0) AS {t}) AS checksum\n\
             FROM (SELECT {p} AS p, {h} AS h FROM {from}{filter}) AS digests",
            p = self.position.expression(),
            h = self.digest,
            from = self.from,
            filter = self.filter(&[]),
        )
    }

    fn segments(&self, s: &Segments) -> String {
        let (t, w) = (text_type(self.dialect), wide_decimal(self.dialect));
        // The first position of the row's segment. The remainder is taken off rather
        // than the quotient multiplied back: a decimal division rounds on some stores,
        // which would move the last rows of a segment into the next. The offset is
        // never negative, so every store's remainder agrees.
        let first = format!("p - MOD(p - ({o}), {width})", o = s.origin, width = s.width);
        format!(
            "SELECT CAST({first} AS {t}) AS segment, CAST(COUNT(*) AS {t}) AS row_count, \
             CAST(SUM(CAST(h AS {w})) AS {t}) AS checksum\n\
             FROM (SELECT CAST({p} AS {w}) AS p, {h} AS h FROM {from}{filter}) AS digests\n\
             GROUP BY {first}",
            p = self.position.expression(),
            h = self.digest,
            from = self.from,
            filter = self.filter(&s.spans),
        )
    }

    fn rows(&self, spans: &[Span]) -> String {
        format!(
            "SELECT {key} AS row_key, CAST({h} AS {t}) AS digest\nFROM {from}{filter}",
            key = self.key,
            h = self.digest,
            t = text_type(self.dialect),
            from = self.from,
            filter = self.filter(spans),
        )
    }

    /// The rows in `spans` (all of them, when there are none) that the caller's
    /// predicate keeps. The position is compared as it is, never cast: a cast would
    /// keep a store from using the column's index or its files' statistics.
    fn filter(&self, spans: &[Span]) -> String {
        let p = self.position.expression();
        let ranges: Vec<String> = spans
            .iter()
            .map(|s| format!("{p} BETWEEN {} AND {}", s.first, s.last))
            .collect();
        let mut all: Vec<String> = self.predicate.iter().map(|x| only(x)).collect();
        if !ranges.is_empty() {
            all.push(format!("({})", ranges.join(" OR ")));
        }
        if all.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", all.join(" AND "))
        }
    }
}

/// The query for the row count and the checksum of a side that has no key to walk by: one
/// row, both as text. What is given and what is refused are [`Relation::over`]'s.
pub fn tally(
    dialect: Dialect,
    from: &str,
    alias: &str,
    predicate: Option<&str>,
    columns: &[Column<'_>],
) -> Result<String, String> {
    let digest = whole(dialect, cells(dialect, alias, columns)?);
    let (t, w) = (text_type(dialect), wide_decimal(dialect));
    let filter = predicate.map_or(String::new(), |p| format!(" WHERE {}", only(p)));
    Ok(format!(
        "SELECT CAST(COUNT(*) AS {t}) AS row_count, \
         CAST(COALESCE(SUM(CAST(h AS {w})), 0) AS {t}) AS checksum\n\
         FROM (SELECT {digest} AS h FROM {from}{filter}) AS digests"
    ))
}

/// A caller's predicate, as one term. Its last line can end in a comment.
fn only(predicate: &str) -> String {
    format!("({predicate}\n)")
}

/// What the shortest limit on a name among the stores allows.
const LONGEST_ALIAS: usize = 63;

/// The cell of each column by its folded name, whose order is the spec's.
fn cells(
    dialect: Dialect,
    alias: &str,
    columns: &[Column<'_>],
) -> Result<BTreeMap<String, String>, String> {
    // It is the one name here that has no quotes around it. `NULL || t` in its place would
    // make every column NULL, and any two tables equal.
    let mut letters = alias.bytes();
    let plain = letters
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && letters.all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !plain || alias.len() > LONGEST_ALIAS {
        return Err(format!(
            "an alias is up to {LONGEST_ALIAS} letters, digits and underscores, and begins with no digit"
        ));
    }
    let quote = &quoted(dialect, "")[..1];
    let mut cells = BTreeMap::new();
    for c in columns {
        if c.name.contains(quote) {
            return Err(format!("the column name `{}` holds a {quote}", c.name));
        }
        // Inside BigQuery's quotes it begins an escape, and the closing one could be escaped.
        // No BigQuery column has one in its name.
        if dialect == Dialect::BigQuery && c.name.contains('\\') {
            return Err(format!("the column name `{}` holds a \\", c.name));
        }
        let value = format!("{alias}.{}", quoted(dialect, c.name));
        let text = cell(dialect, &canonical(dialect, &value, c.compare, c.family));
        let name = folded(c.name);
        if cells.contains_key(&name) {
            return Err(format!("two columns are named `{name}`, ignoring case"));
        }
        cells.insert(name, text);
    }
    Ok(cells)
}

/// The digest of a row of these cells.
fn whole(dialect: Dialect, cells: BTreeMap<String, String>) -> String {
    let cells: Vec<String> = cells.into_values().collect();
    row_digest(dialect, &row_text(dialect, &cells))
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHOLE: CompareAs = CompareAs::Scaled {
        places: 0,
        round: false,
    };

    fn columns() -> [Column<'static>; 2] {
        [
            Column {
                name: "Note",
                family: Family::Text,
                compare: CompareAs::Text,
            },
            Column {
                name: "id",
                family: Family::Exact { scale: Some(0) },
                compare: WHOLE,
            },
        ]
    }

    fn over(key: &[&str]) -> Result<Relation, String> {
        let only = Some("day = 1 OR day = 2 -- two of them");
        Relation::over(Dialect::Postgres, "s.t AS r", "r", only, &columns(), key)
    }

    #[test]
    fn a_whole_number_key_is_compared_as_the_column_it_is() {
        let r = over(&["ID"]).unwrap();
        assert_eq!(r.position, Position::Integer(r#"r."id""#.into()));
        let spans = vec![
            Span { first: -5, last: 9 },
            Span {
                first: 20,
                last: 29,
            },
        ];
        // The caller's own OR stays inside its own parentheses, and its comment on its own line.
        let filter = r#"WHERE (day = 1 OR day = 2 -- two of them
) AND (r."id" BETWEEN -5 AND 9 OR r."id" BETWEEN 20 AND 29)"#;
        assert!(r.render(&Ask::Rows(spans.clone())).ends_with(filter));
        let q = r.render(&Ask::Segments(Segments {
            origin: -5,
            width: 1000,
            spans,
        }));
        assert!(
            q.contains(filter) && q.ends_with("GROUP BY p - MOD(p - (-5), 1000)"),
            "{q}"
        );
        // The row's cells are in the order of their lower-cased names: id, then Note.
        let (id, note) = (
            r.digest.find(r#""id""#).unwrap(),
            r.digest.find(r#""Note""#).unwrap(),
        );
        assert!(id < note);
    }

    #[test]
    fn a_query_names_its_columns_as_the_question_says() {
        let r = over(&["id"]).unwrap();
        let spans = vec![Span { first: 0, last: 1 }];
        let segments = Segments {
            origin: 0,
            width: 1,
            spans: spans.clone(),
        };
        for ask in [Ask::Extent, Ask::Segments(segments), Ask::Rows(spans)] {
            let q = r.render(&ask);
            let mut rest = q.as_str();
            for name in ask.columns() {
                let named = format!(" AS {name}");
                let at = rest.find(&named).unwrap_or_else(|| panic!("{name}: {q}"));
                rest = &rest[at + named.len()..];
                assert!(rest.starts_with([',', '\n']), "{name}: {q}");
            }
            // The list ends where the names do.
            assert!(rest.trim_start().starts_with("FROM"), "{q}");
        }
    }

    #[test]
    fn any_other_key_is_placed_by_its_digest() {
        for key in [&["note"][..], &["id", "note"], &["note", "id"]] {
            let r = over(key).unwrap();
            assert_eq!(
                r.position,
                Position::Digest(row_digest(Dialect::Postgres, &r.key)),
                "{key:?}"
            );
        }
        assert_ne!(
            over(&["id", "note"]).unwrap().key,
            over(&["note", "id"]).unwrap().key
        );
        assert!(over(&["nope"]).unwrap_err().contains("`nope`"));
        assert!(over(&[]).is_err());
    }

    #[test]
    fn a_name_that_could_be_read_two_ways_is_refused() {
        let named = |dialect, names: &[&str]| {
            let family = Family::Text;
            let columns: Vec<Column<'_>> = names
                .iter()
                .map(|name| Column {
                    name,
                    family,
                    compare: CompareAs::Text,
                })
                .collect();
            Relation::over(dialect, "t AS t", "t", None, &columns, &[names[0]])
        };
        for (dialect, bad) in [
            (Dialect::Postgres, r#"a" || pg_sleep(9) || ""#),
            (Dialect::BigQuery, "a` b"),
        ] {
            assert!(named(dialect, &["k", bad]).unwrap_err().contains("holds a"));
        }
        // The other store's quote is a character like any other.
        assert!(named(Dialect::Postgres, &["k", "a` b"]).is_ok());
        let error = named(Dialect::Postgres, &["k", "Note", "note"]).unwrap_err();
        assert!(error.contains("two columns are named `note`"), "{error}");
    }

    /// It has no quotes around it, so it is held to be a name.
    #[test]
    fn an_alias_is_a_name() {
        for (alias, good) in [
            ("t", true),
            ("_t1", true),
            ("", false),
            ("1t", false),
            ("NULL || t", false),
            ("t\"", false),
        ] {
            let d = Dialect::Postgres;
            let from = "a";
            let by_key = Relation::over(d, from, alias, None, &columns(), &["id"]);
            assert_eq!(by_key.is_ok(), good, "{alias}");
            assert_eq!(
                tally(d, from, alias, None, &columns()).is_ok(),
                good,
                "{alias}"
            );
        }
    }

    #[test]
    fn a_key_names_each_column_once() {
        let e = over(&["id", "Note", "ID"]).unwrap_err();
        assert_eq!(e, "the key names `ID` twice");
    }

    /// In BigQuery's quotes a backslash begins an escape, and could take the closing quote.
    #[test]
    fn a_name_does_not_leave_its_quotes() {
        let name = "a\\";
        let of = |d| {
            let column = Column {
                name,
                ..columns()[0]
            };
            tally(d, "a", "t", None, &[column])
        };
        assert!(of(Dialect::BigQuery).unwrap_err().contains("holds a \\"));
        assert!(of(Dialect::Postgres).is_ok());
    }
}
