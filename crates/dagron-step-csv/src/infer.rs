//! `init`: draft a recipe from a sample, so nobody starts from a blank page.
//!
//! The draft is deliberately conservative. It renames awkward headers to
//! snake_case, selects every column (so dropping one is deleting a line), trims,
//! and casts a column only when **every** non-empty sampled value parses: a cast
//! drops the rows it cannot read, and a draft must not drop rows its author has
//! not seen. A column that nearly parses gets a comment instead, with its share
//! and the values in the way, which is where the author's next edit goes.

use crate::engine::{is_date, is_timestamp, round_decimal, DECIMAL_DIGITS};
use crate::spec::is_decimal;

/// A column's type, as far as the sample shows.
#[derive(Debug, Clone, PartialEq)]
enum Guess {
    Int,
    Decimal(usize),
    Date,
    Timestamp,
}

impl Guess {
    fn yaml(&self) -> String {
        match self {
            Guess::Int => "int".into(),
            Guess::Decimal(n) => format!("decimal({n})"),
            Guess::Date => "date".into(),
            Guess::Timestamp => "timestamp".into(),
        }
    }
}

fn is_int(v: &str) -> bool {
    let body = v.strip_prefix(['+', '-']).unwrap_or(v);
    !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) && v.parse::<i64>().is_ok()
}

fn fraction_digits(v: &str) -> usize {
    v.split_once('.').map(|(_, f)| f.len()).unwrap_or(0)
}

/// What one column's sampled values say.
#[derive(Debug)]
struct Column {
    /// Every non-empty value parses as this.
    cast: Option<Guess>,
    /// Every value is digits, but they read as a code, not a number: an `int`
    /// cast would rewrite `01234` as `1234`. The reason, for the comment.
    code: Option<&'static str>,
    /// Not every value parses, but at least 80% do: the share and two that do not.
    near: Option<(Guess, f64, Vec<String>)>,
    empty: bool,
}

/// Names that hold codes made of digits: postcodes, phone numbers, account codes.
fn names_a_code(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    ["zip", "post", "postal", "phone", "code", "tel"].iter().any(|w| n.contains(w))
}

fn column(name: &str, values: &[&str]) -> Column {
    let filled: Vec<&str> = values.iter().map(|v| v.trim()).filter(|v| !v.is_empty()).collect();
    if filled.is_empty() {
        return Column { cast: None, code: None, near: None, empty: true };
    }
    let digits = filled.iter().filter(|v| is_decimal(v)).map(|v| fraction_digits(v)).max().unwrap_or(0).min(DECIMAL_DIGITS);
    // A value fits `decimal(digits)` only if the cast keeps it: one with more
    // digits in all than a decimal holds once written at that scale does not.
    let decimal = |v: &str| round_decimal(v, digits as u8).is_some();
    let candidates = [
        (Guess::Int, filled.iter().filter(|v| is_int(v)).count()),
        (Guess::Decimal(digits), filled.iter().filter(|v| decimal(v)).count()),
        (Guess::Date, filled.iter().filter(|v| is_date(v)).count()),
        (Guess::Timestamp, filled.iter().filter(|v| is_timestamp(v)).count()),
    ];
    // In this order a column of integers is `int`, not `decimal(0)`.
    if let Some((g, _)) = candidates.iter().find(|(_, ok)| *ok == filled.len()) {
        if *g == Guess::Int {
            let leading_zero = filled.iter().any(|v| v.trim_start_matches(['+', '-']).len() > 1 && v.trim_start_matches(['+', '-']).starts_with('0'));
            let code = if leading_zero {
                Some("has values with a leading zero")
            } else if names_a_code(name) {
                Some("is named like a code")
            } else {
                None
            };
            if code.is_some() {
                return Column { cast: None, code, near: None, empty: false };
            }
        }
        return Column { cast: Some(g.clone()), code: None, near: None, empty: false };
    }
    let (g, ok) = candidates.iter().max_by_key(|(_, ok)| *ok).expect("four candidates");
    let share = *ok as f64 / filled.len() as f64;
    let near = (share >= 0.8).then(|| {
        let fits = |v: &str| match g {
            Guess::Int => is_int(v),
            Guess::Decimal(_) => decimal(v),
            Guess::Date => is_date(v),
            Guess::Timestamp => is_timestamp(v),
        };
        let mut misfits: Vec<String> = Vec::new();
        for v in &filled {
            if !fits(v) && !misfits.iter().any(|m| m == v) {
                misfits.push(v.to_string());
            }
            if misfits.len() == 2 {
                break;
            }
        }
        (g.clone(), share, misfits)
    });
    Column { cast: None, code: None, near, empty: false }
}

/// `Signup Date` -> `signup_date`; `Email` -> `email`. Empty when nothing is left.
fn snake(name: &str) -> String {
    let mut out = String::new();
    let mut prev_lower = false;
    for c in name.trim().chars() {
        if c.is_ascii_alphanumeric() {
            if c.is_ascii_uppercase() && prev_lower {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
            prev_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
        } else {
            if !out.ends_with('_') && !out.is_empty() {
                out.push('_');
            }
            prev_lower = false;
        }
    }
    out.trim_end_matches('_').to_string()
}

/// A column name as a YAML key or list item: bare when that reads back as the
/// same string in YAML 1.2 (and in YAML 1.1 tools), quoted otherwise.
fn yaml_name(name: &str) -> String {
    let plain = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    let reserved = ["true", "false", "null", "yes", "no", "on", "off", "y", "n"].contains(&name.to_ascii_lowercase().as_str());
    if plain && !reserved {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\""))
    }
}

/// The draft recipe, as YAML text with comments.
pub fn draft(header: &[String], rows: &[Vec<String>], source: &str) -> String {
    let mut names: Vec<String> = header.to_vec();
    let mut renames: Vec<(String, String)> = Vec::new();
    for (i, h) in header.iter().enumerate() {
        let s = snake(h);
        if !s.is_empty() && s != *h && !names.contains(&s) {
            renames.push((h.clone(), s.clone()));
            names[i] = s;
        }
    }

    let columns: Vec<Column> = (0..header.len())
        .map(|i| column(&names[i], &rows.iter().map(|r| r.get(i).map(String::as_str).unwrap_or("")).collect::<Vec<_>>()))
        .collect();

    let mut out = Vec::new();
    out.push(format!("# Drafted by `dagron-step-csv init` from {source} ({} rows read).", rows.len()));
    out.push("# Review every line. Check it against the file: dagron-step-csv --check".into());
    out.push("# Preview what each step drops:              dagron-step-csv preview".into());
    out.push("version: 1".into());
    out.push("steps:".into());
    if !renames.is_empty() {
        let pairs: Vec<String> =
            renames.iter().map(|(a, b)| format!("{}: {}", yaml_name(a), yaml_name(b))).collect();
        out.push(format!("  - rename:    {{ {} }}", pairs.join(", ")));
    }
    out.push(format!("  - select:    [{}]", names.iter().map(|n| yaml_name(n)).collect::<Vec<_>>().join(", ")));
    out.push("  - transform: { \"*\": trim }".into());
    let casts: Vec<String> = names
        .iter()
        .zip(&columns)
        .filter_map(|(n, c)| c.cast.as_ref().map(|g| format!("{}: {}", yaml_name(n), g.yaml())))
        .collect();
    if !casts.is_empty() {
        out.push(format!("  - cast:      {{ {} }}", casts.join(", ")));
    }
    for (n, c) in names.iter().zip(&columns) {
        if let Some((g, share, misfits)) = &c.near {
            let eg: Vec<String> = misfits.iter().map(|m| format!("{m:?}")).collect();
            out.push(format!(
                "  # {n}: {:.0}% of the sample is {}; a cast would drop the rest, e.g. {}.",
                (share * 100.0).floor(),
                g.yaml(),
                eg.join(", ")
            ));
            out.push(format!(
                "  #   Put those in shape first (a `replace`), then: - cast: {{ {}: {} }}",
                yaml_name(n),
                g.yaml()
            ));
        } else if let Some(why) = c.code {
            out.push(format!(
                "  # {n}: all digits, but it {why}, so it is left as text (an int cast would turn 01234 into 1234)."
            ));
        } else if c.empty {
            out.push(format!("  # {n}: empty in every sampled row."));
        }
    }
    out.push(String::new());
    out.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(r: &[&[&str]]) -> Vec<Vec<String>> {
        r.iter().map(|row| row.iter().map(|s| s.to_string()).collect()).collect()
    }

    #[test]
    fn snake_names() {
        assert_eq!(snake("Email"), "email");
        assert_eq!(snake("Signup Date"), "signup_date");
        assert_eq!(snake("signupDate"), "signup_date");
        assert_eq!(snake("  Amount (USD) "), "amount_usd");
        assert_eq!(snake("id"), "id");
        assert_eq!(snake("%%"), "");
    }

    #[test]
    fn yaml_names_quote_what_would_not_read_back() {
        assert_eq!(yaml_name("email"), "email");
        assert_eq!(yaml_name("Signup Date"), "\"Signup Date\"");
        assert_eq!(yaml_name("no"), "\"no\"");
        assert_eq!(yaml_name("2024"), "\"2024\"");
        assert_eq!(yaml_name("a\"b"), "\"a\\\"b\"");
    }

    /// `cast` is drafted only where every value survives it: a decimal the
    /// cast would refuse at the drafted scale (more than 18 digits in all) is
    /// not one, so no row the cast would drop is called a fit.
    #[test]
    fn a_decimal_is_drafted_only_at_a_scale_every_value_fits() {
        let cast = |values: &[&str]| column("n", values).cast.map(|g| g.yaml());
        assert_eq!(cast(&["1.50", "12.345"]).as_deref(), Some("decimal(3)"));
        // 19 decimals: written at 18 it is 19 digits in all.
        assert_eq!(cast(&["1.2345678901234567890"]), None);
        // decimal(10) holds the first (18 digits) but not the second (21).
        assert_eq!(cast(&["12345678.1234567890", "99999999999"]), None);
        let c = column("n", &["12345678.1234567890", "99999999999", "1.5", "2.5", "3.5"]);
        let (g, share, misfits) = c.near.expect("most values fit");
        assert_eq!((g.yaml(), share, misfits), ("decimal(10)".to_string(), 0.8, vec!["99999999999".to_string()]));
    }

    #[test]
    fn a_column_of_timestamps_is_cast_as_one_and_a_date_stays_a_date() {
        let header: Vec<String> = ["at", "day"].iter().map(|s| s.to_string()).collect();
        let sample = rows(&[
            &["2026-11-18T09:30:00Z", "2026-11-18"],
            &["2026-11-18 10:00", "2026-11-19"],
            &["2026-11-19T08:00:00.5+08:00", ""],
        ]);
        let d = draft(&header, &sample, "events.csv");
        assert!(d.contains("- cast:      { at: timestamp, day: date }"), "{d}");
    }

    #[test]
    fn casts_only_what_always_parses_and_comments_the_near_misses() {
        let header: Vec<String> =
            ["id", "Email", "amount", "Signup Date", "notes", "postcode", "sku"].iter().map(|s| s.to_string()).collect();
        let sample = rows(&[
            &[" 1", "A@x.io", "1.50", "2024-01-02", "", "10115", "0042"],
            &["2", "b@x.io", "2", "2024-02-30", "", "20095", "1043"],
            &["3", "c@x.io", "3.25", "2024-03-04", "", "80331", "2044"],
            &["4", "d@x.io", "N/A", "2024-03-05", "", "50667", "3045"],
            &["5", "e@x.io", "4", "", "", "60311", "4046"],
            &["6", "f@x.io", "5", "2024-03-06", "", "70173", "5047"],
        ]);
        let d = draft(&header, &sample, "orders.csv");
        assert!(d.contains("- rename:    { Email: email, \"Signup Date\": signup_date }"), "{d}");
        assert!(d.contains("- select:    [id, email, amount, signup_date, notes, postcode, sku]"), "{d}");
        assert!(d.contains("- cast:      { id: int }"), "{d}");
        assert!(d.contains("# amount: 83% of the sample is decimal(2); a cast would drop the rest, e.g. \"N/A\"."), "{d}");
        assert!(d.contains("# signup_date: 80% of the sample is date"), "{d}");
        assert!(d.contains("# notes: empty in every sampled row."), "{d}");
        assert!(d.contains("# postcode: all digits, but it is named like a code, so it is left as text"), "{d}");
        assert!(d.contains("# sku: all digits, but it has values with a leading zero"), "{d}");
        // A draft is a recipe: it parses and compiles against the header it came from.
        let recipe = crate::spec::parse(&d).unwrap();
        crate::engine::compile(&header, &recipe).unwrap();
    }
}
