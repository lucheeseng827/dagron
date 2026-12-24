//! A canonical value as a person writes it, to name a row by its key.

use row_digest_spec::CompareAs;

const DAY: i64 = 86_400_000_000;

/// `value`, a canonical text ([`crate::values`]), written as the column it came from
/// would show it: `1.50` for `150` at two places, `2026-06-20` for a count of days, and
/// a timestamp in UTC. For a person or a log; the canonical text is what compares.
///
/// A text that is not a number where one belongs (Postgres' `NaN`), and a day past what
/// can be counted, are given as they are.
///
/// ```
/// use row_digest_spec::CompareAs;
/// use dagron_bisect::readable;
/// assert_eq!(readable(CompareAs::Date, "20624"), "2026-06-20");
/// assert_eq!(readable(CompareAs::Text, "20624"), "20624");
/// ```
pub fn readable(compare: CompareAs, value: &str) -> String {
    let as_it_is = || value.to_string();
    match compare {
        CompareAs::Boolean => match value {
            "1" => "true".into(),
            "0" => "false".into(),
            _ => as_it_is(),
        },
        CompareAs::Scaled { places, .. } => point(value, places as usize),
        CompareAs::Date => match value.parse().ok().and_then(date) {
            Some(date) => date,
            None => as_it_is(),
        },
        CompareAs::Timestamp => match value.parse::<i64>() {
            Ok(micros) => match date(micros.div_euclid(DAY)) {
                Some(date) => format!("{date} {}", time(micros.rem_euclid(DAY))),
                None => as_it_is(),
            },
            Err(_) => as_it_is(),
        },
        // Text, and whatever a later version of the spec compares as.
        _ => as_it_is(),
    }
}

/// `digits` with its last `places` after a point.
fn point(value: &str, places: usize) -> String {
    let (sign, digits) = match value.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", value),
    };
    if places == 0 || digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return value.to_string();
    }
    let digits = format!("{digits:0>width$}", width = places + 1);
    let (whole, fraction) = digits.split_at(digits.len() - places);
    format!("{sign}{whole}.{fraction}")
}

/// The date `days` after 1970-01-01, in the proleptic Gregorian calendar.
///
/// Counted in years that start on 1 March, so that a leap day is a year's last, and in
/// eras of 400 years, which all have the same number of days.
fn date(days: i64) -> Option<String> {
    const ERA: i64 = 146_097;
    // 1970-01-01 is this many days after 0000-03-01.
    let days = days.checked_add(719_468)?;
    let (era, day) = (days.div_euclid(ERA), days.rem_euclid(ERA));
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let (month, next) = if month < 10 {
        (month + 3, 0)
    } else {
        (month - 9, 1)
    };
    let year = year + era * 400 + next;
    Some(format!("{year:04}-{month:02}-{day:02}"))
}

/// A time of day from its microseconds, with a fraction only when it has one.
fn time(micros: i64) -> String {
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let clock = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    match fraction {
        0 => clock,
        f => format!("{clock}.{f:06}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_number_gets_its_point_back() {
        let at = |places, value| {
            let round = false;
            readable(CompareAs::Scaled { places, round }, value)
        };
        assert_eq!(at(0, "-42"), "-42");
        assert_eq!(at(2, "150"), "1.50");
        assert_eq!(at(2, "-5"), "-0.05");
        assert_eq!(at(2, "0"), "0.00");
        assert_eq!(at(6, "NaN"), "NaN");
        assert_eq!(at(6, "-Infinity"), "-Infinity");
    }

    #[test]
    fn a_day_is_a_date_on_either_side_of_a_leap_day() {
        // Each is what Postgres gives for `DATE '1970-01-01' + n`.
        for (days, date) in [
            ("0", "1970-01-01"),
            ("-1", "1969-12-31"),
            ("11015", "2000-02-28"),
            ("11016", "2000-02-29"),
            ("11017", "2000-03-01"),
            ("20624", "2026-06-20"),
            ("47540", "2100-02-28"),
            ("47541", "2100-03-01"),
            ("-719162", "0001-01-01"),
        ] {
            assert_eq!(readable(CompareAs::Date, days), date, "{days}");
        }
        let past = i64::MAX.to_string();
        assert_eq!(readable(CompareAs::Date, &past), past);
    }

    #[test]
    fn a_timestamp_before_1970_counts_back_into_its_day() {
        let at = |micros| readable(CompareAs::Timestamp, micros);
        assert_eq!(at("1781956800123456"), "2026-06-20 12:00:00.123456");
        assert_eq!(at("0"), "1970-01-01 00:00:00");
        assert_eq!(at("-1"), "1969-12-31 23:59:59.999999");
        assert_eq!(at("infinity"), "infinity");
    }
}
