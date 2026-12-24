//! The spec in Rust: the digest of a row a program already holds, equal to the one
//! [`crate::sql`] makes a store compute.
//!
//! The caller brings each value to its canonical form's *number* (days, microseconds,
//! the scaled integer); this module writes the text and hashes it. Bringing a value
//! to that number is where a host's own types come in (an Arrow `Date32` is already
//! days since 1970-01-01), so it is left to the host.

use md5::{Digest, Md5};

use crate::MAX_PLACES;

/// One value, already in the form its [`crate::CompareAs`] names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Value<'a> {
    Null,
    /// The value × 10^places, as an integer. One that carries more places is rounded by
    /// the caller, with a 5 going away from zero.
    Scaled(i128),
    Boolean(bool),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01 00:00:00 UTC.
    Timestamp(i64),
    Text(&'a str),
    /// A float's canonical text, as [`float_text`] gives it.
    Float(&'a str),
}

/// The canonical text of a float compared at `places` places: its shortest decimal
/// form that reads back as the same float, rounded to `places` places with a 5 going
/// away from zero, times 10^places. NaN and the infinities are their names.
///
/// `None` is a float the spec refuses, whose scaled value does not fit 38 digits, or more
/// places than [`crate::MAX_PLACES`].
/// A single-precision float is widened first (`f64::from`), which is exact.
pub fn float_text(value: f64, places: u32) -> Option<String> {
    if places > MAX_PLACES {
        return None;
    }
    if value.is_nan() {
        return Some("NaN".into());
    }
    if value.is_infinite() {
        return Some(if value > 0.0 { "Infinity" } else { "-Infinity" }.into());
    }
    decimal_text(&shortest(value), places)
}

/// A float's shortest decimal text, without an exponent: the fewest digits that read back
/// as the same float, and of those the closest to it. Where two are equally close, as
/// `1125899906842624.2` and `.3` are to 1125899906842624.25, it is the one whose last
/// digit is even.
///
/// Postgres and DuckDB print that one. Rust prints the one further from zero.
fn shortest(value: f64) -> String {
    let text = value.to_string();
    // Only a float with a fraction is ever halfway between two texts. Whole ones are
    // written exactly up to 2^53, and past it lie closer together than two texts do.
    let Some(point) = text.find('.') else {
        return text;
    };
    let (before, last) = text.split_at(text.len() - 1);
    let last = last.as_bytes()[0];
    if last % 2 == 0 {
        return text; // The byte of a digit is even where the digit is.
    }
    // Halfway takes one decimal place more than the texts have. A float needs no more
    // than `places` of them if it is whole when multiplied by 2^places.
    let places = text.len() - point;
    if (value * 2f64.powi(places as i32)).fract() != 0.0 {
        return text;
    }
    let exact = format!("{value:.places$}");
    for even in [last - 1, last + 1] {
        let halfway = format!("{before}{}5", char::from(last.min(even)));
        let other = format!("{before}{}", char::from(even));
        if exact == halfway && other.parse() == Ok(value) {
            return other;
        }
    }
    text
}

/// The canonical text of a decimal compared at `places` places, from its own decimal
/// digits (`-12.50`, with no exponent): rounded with a 5 going away from zero, times
/// 10^places.
///
/// `None` is one the spec refuses, whose scaled value does not fit 38 digits, a text that is
/// not a decimal, or more places than [`crate::MAX_PLACES`].
pub fn decimal_text(decimal: &str, places: u32) -> Option<String> {
    let (negative, text) = match decimal.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, decimal),
    };
    let (int, frac) = text.split_once('.').unwrap_or((text, ""));
    let whole = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if (int.is_empty() && frac.is_empty()) || !whole(int) || !whole(frac) || places > MAX_PLACES {
        return None;
    }
    let places = places as usize;
    let mut digits = int.to_string();
    digits.extend(frac.chars().chain(std::iter::repeat('0')).take(places));
    let digits = digits.trim_start_matches('0');
    if digits.len() > 38 {
        return None;
    }
    let up = frac.as_bytes().get(places).is_some_and(|d| *d >= b'5');
    let scaled = digits.parse::<u128>().unwrap_or(0) + u128::from(up);
    if scaled >= 10u128.pow(38) {
        return None;
    }
    Some(if negative && scaled != 0 {
        format!("-{scaled}")
    } else {
        scaled.to_string()
    })
}

/// Append one cell to `out`: `length:text`, or `N` for NULL. The length is in
/// characters, as SQL's `LENGTH` counts on every supported store.
pub fn write_cell(out: &mut String, value: &Value<'_>) {
    let text = match value {
        Value::Null => {
            out.push('N');
            return;
        }
        Value::Scaled(n) => n.to_string(),
        Value::Boolean(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Date(days) => days.to_string(),
        Value::Timestamp(micros) => micros.to_string(),
        Value::Text(s) | Value::Float(s) => {
            out.push_str(&s.chars().count().to_string());
            out.push(':');
            out.push_str(s);
            return;
        }
    };
    // Digits and a sign: one byte per character.
    out.push_str(&text.len().to_string());
    out.push(':');
    out.push_str(&text);
}

/// A row's text. `values` must be in the order of their columns' names ([`crate::folded`]).
pub fn row_text(values: &[Value<'_>]) -> String {
    let mut out = String::new();
    for v in values {
        write_cell(&mut out, v);
    }
    out
}

/// The digest of a row text: the first 15 hex digits of its MD5, which are its
/// first 60 bits.
pub fn digest(row_text: &str) -> u64 {
    let hash = Md5::digest(row_text.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&hash[..8]);
    u64::from_be_bytes(first) >> 4
}

/// The digest of a row.
pub fn row_digest(values: &[Value<'_>]) -> u64 {
    digest(&row_text(values))
}

/// What two sides compare: how many rows, and the sum of their digests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Checksum {
    pub row_count: u64,
    /// The sum of 60-bit digests. 2⁶⁴ rows of them fit a `u128`.
    pub sum: u128,
}

impl Checksum {
    pub fn add(&mut self, digest: u64) {
        self.row_count += 1;
        self.sum += u128::from(digest);
    }
}

impl FromIterator<u64> for Checksum {
    fn from_iter<I: IntoIterator<Item = u64>>(digests: I) -> Self {
        let mut c = Checksum::default();
        for d in digests {
            c.add(d);
        }
        c
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cell_is_its_length_then_its_text_and_null_is_not_empty() {
        let row = [
            Value::Scaled(150),
            Value::Scaled(-5),
            Value::Boolean(true),
            Value::Date(20624),
            Value::Timestamp(1_782_000_000_000_000),
            Value::Text(""),
            Value::Null,
            Value::Text("héllo"),
        ];
        assert_eq!(
            row_text(&row),
            "3:1502:-51:15:2062416:17820000000000000:N5:héllo"
        );
    }

    /// `md5("")` is `d41d8cd98f00b204…` and `md5("abc")` is `900150983cd24fb0…`
    /// (RFC 1321). The digest is the first 15 hex digits of each.
    #[test]
    fn the_digest_is_the_first_fifteen_hex_digits_of_the_md5() {
        assert_eq!(digest(""), 0xd41d8cd98f00b20);
        assert_eq!(digest("abc"), 0x900150983cd24fb);
        assert!(digest("abc") < 1 << crate::DIGEST_BITS);
    }

    // The literals carry more digits than their floats hold, on purpose.
    #[test]
    #[allow(clippy::excessive_precision)]
    fn a_float_is_its_shortest_text_rounded_away_from_zero() {
        let at6 = |v: f64| float_text(v, 6).unwrap();
        assert_eq!(at6(0.1), "100000");
        assert_eq!(at6(-2.5), "-2500000");
        assert_eq!(at6(1e-7), "0");
        assert_eq!(at6(-1e-7), "0");
        assert_eq!(at6(-0.0), "0");
        // 0.5000005 is stored just under the tie; its shortest text is the tie.
        assert_eq!(at6(0.5000005), "500001");
        assert_eq!(at6(0.0000005), "1");
        assert_eq!(at6(-0.0000005), "-1");
        // Seventeen significant digits are all a double's shortest text can have.
        assert_eq!(at6(123456789012.345678), "123456789012345670");
        // Two texts of that length are equally close to each of these: the even one.
        assert_eq!(at6(1125899906842624.25), "1125899906842624200000");
        assert_eq!(at6(1125899906842624.75), "1125899906842624800000");
        assert_eq!(at6(-562949953421312.25), "-562949953421312200000");
        assert_eq!(at6(1e22), "10000000000000000000000000000");
        // A `real` holding 123456.789, widened: 123456.7890625.
        assert_eq!(at6(f64::from(123456.789_f32)), "123456789063");
        assert_eq!(at6(f64::from(0.1_f32)), "100000");
        assert_eq!(float_text(2.5, 0).unwrap(), "3");
        assert_eq!(float_text(1.5, 18).unwrap(), "1500000000000000000");
        assert_eq!(at6(f64::NAN), "NaN");
        assert_eq!(at6(f64::NEG_INFINITY), "-Infinity");
        // Past 38 digits there is no decimal to hold it, and past 18 places no comparison.
        assert_eq!(float_text(1e33, 6), None);
        assert_eq!(
            (float_text(1.5, 19), float_text(f64::NAN, 19)),
            (None, None)
        );
        assert_eq!(float_text(9.9e31, 6).unwrap().len(), 38);
        assert_eq!(
            row_text(&[Value::Float(&at6(0.1)), Value::Float("NaN")]),
            "6:1000003:NaN"
        );
    }

    #[test]
    fn a_decimal_is_rounded_from_its_own_digits() {
        let at2 = |s: &str| decimal_text(s, 2);
        assert_eq!(at2("1.5").as_deref(), Some("150"));
        assert_eq!(at2("-0.005").as_deref(), Some("-1"));
        assert_eq!(at2("-0.004").as_deref(), Some("0"));
        assert_eq!(at2("007").as_deref(), Some("700"));
        assert_eq!(at2(".5").as_deref(), Some("50"));
        let nines = "9".repeat(36);
        assert_eq!(at2(&nines).map(|t| t.len()), Some(38));
        // One digit more, and one that rounding makes.
        assert_eq!(at2(&"9".repeat(37)), None);
        assert_eq!(at2(&format!("{nines}.999")), None);
        for no in [
            "", "-", ".", "-.", "1e3", "1,5", "+1", "--1", "1.2.3", "NaN",
        ] {
            assert_eq!(at2(no), None, "{no}");
        }
        assert_eq!(
            (decimal_text("1", 19), decimal_text("1", u32::MAX)),
            (None, None)
        );
    }

    #[test]
    fn a_checksum_ignores_order_and_counts_a_duplicate_twice() {
        let (a, b) = (
            row_digest(&[Value::Text("a")]),
            row_digest(&[Value::Text("b")]),
        );
        let ab: Checksum = [a, b].into_iter().collect();
        let ba: Checksum = [b, a].into_iter().collect();
        let aab: Checksum = [a, a, b].into_iter().collect();
        assert_eq!(ab, ba);
        assert_ne!(ab.sum, aab.sum);
        assert_eq!(aab.row_count, 3);
        // A cell boundary is part of the text: ("ab", "") is not ("a", "b").
        assert_ne!(
            row_digest(&[Value::Text("ab"), Value::Text("")]),
            row_digest(&[Value::Text("a"), Value::Text("b")])
        );
    }
}
