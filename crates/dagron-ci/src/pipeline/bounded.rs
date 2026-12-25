//! A pipeline file's YAML, bounded in what its aliases make of it.
//!
//! An alias (`*name`) is a few bytes of the file and the whole of what it
//! names in the value, so that a file well under the size dagron-ci reads can
//! come to gigabytes. A file is weighed before it is read, with nothing of it
//! kept, and one that is too heavy is refused.

use std::cell::Cell;
use std::fmt;

use serde::de::{DeserializeOwned, DeserializeSeed, EnumAccess, Error, MapAccess, SeqAccess, VariantAccess, Visitor};
use serde::Deserializer;

/// The most a file may weigh, in bytes of memory. One of 256 KiB, the most
/// that is read of one, weighs a quarter of it as people write them, and all
/// but this much where it is one list from end to end.
pub(super) const MAX_WEIGHT: usize = 16 * 1024 * 1024;

/// The most the files of one commit may, together: they are held at once.
pub(crate) const MAX_TOGETHER: usize = 4 * MAX_WEIGHT;

/// A value where it stands, in a list with room to grow.
const VALUE: usize = 64;

/// A mapping is made of nodes with room for eleven entries each, whether it
/// has one or eleven, and of one node more for each six from there on.
const NODE: usize = 640;
const NODE_ENTRIES: usize = 6;

/// `serde_yaml::from_str`, of a file that weighs no more than one may.
pub(super) fn from_str<T: DeserializeOwned>(text: &str) -> Result<T, serde_yaml::Error> {
    weigh(text, MAX_WEIGHT).map_err(serde_yaml::Error::custom)?;
    serde_yaml::from_str(text)
}

/// What the file `text` weighs, where that is no more than a file may and no
/// more than `left`, which is what its commit's files may still weigh. Else why
/// it is refused. One that is no YAML weighs nothing: who reads it says so.
pub(crate) fn weigh(text: &str, left: usize) -> Result<usize, String> {
    let may = MAX_WEIGHT.min(left);
    let remains = Cell::new(Some(may));
    let weighed = Weigh { left: &remains, depth: 0 }.deserialize(serde_yaml::Deserializer::from_str(text));
    match (remains.get(), weighed) {
        (Some(remains), Ok(())) => Ok(may - remains),
        (Some(_), Err(_)) => Ok(0),
        (None, _) => {
            let (with, most) = match may == MAX_WEIGHT {
                true => ("", MAX_WEIGHT),
                false => ("with the commit's other pipeline files, ", MAX_TOGETHER),
            };
            Err(format!(
                "{with}it comes to more than the {} MiB of memory that is given to it, each alias \
                 (`*name`) counted as all it names: make it smaller",
                most >> 20
            ))
        }
    }
}

/// What `value` weighs, where that is no more than `left`.
pub(super) fn weigh_value(value: &serde_yaml::Value, left: usize) -> Option<usize> {
    let remains = Cell::new(Some(left));
    let _ = Weigh { left: &remains, depth: 0 }.deserialize(value);
    remains.get().map(|remains| left - remains)
}

#[derive(Clone, Copy)]
struct Weigh<'a> {
    /// What the file may still weigh; none, once it is too heavy.
    left: &'a Cell<Option<usize>>,
    /// How many lists and mappings the value is in: what starts each of its
    /// lines in the workflow it is compiled to.
    depth: usize,
}

impl Weigh<'_> {
    fn take<E: Error>(&self, weight: usize) -> Result<(), E> {
        self.left.set(self.left.get().and_then(|left| left.checked_sub(weight)));
        match self.left.get() {
            Some(_) => Ok(()),
            None => Err(E::custom("too heavy")),
        }
    }

    fn within(self) -> Self {
        Weigh { depth: self.depth + 1, ..self }
    }
}

impl<'de> DeserializeSeed<'de> for Weigh<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        self.take(VALUE + 2 * self.depth)?;
        deserializer.deserialize_any(self)
    }
}

/// A scalar that is no text: it is all in its [`VALUE`].
macro_rules! scalar {
    ($($visit:ident: $of:ty),*) => {$(
        fn $visit<E: Error>(self, _: $of) -> Result<(), E> {
            Ok(())
        }
    )*};
}

impl<'de> Visitor<'de> for Weigh<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any YAML value")
    }

    scalar!(visit_bool: bool, visit_i64: i64, visit_u64: u64, visit_i128: i128, visit_u128: u128,
            visit_f64: f64);

    fn visit_str<E: Error>(self, value: &str) -> Result<(), E> {
        let lines = value.bytes().filter(|b| *b == b'\n').count();
        self.take(32 + value.len() + lines * 2 * self.depth)
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_none<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<(), A::Error> {
        while items.next_element_seed(self.within())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<(), A::Error> {
        let mut n = 0usize;
        while entries.next_key_seed(self)?.is_some() {
            if n.is_multiple_of(NODE_ENTRIES) {
                self.take(NODE)?;
            }
            n += 1;
            entries.next_value_seed(self.within())?;
        }
        Ok(())
    }

    /// A value with a tag, as GitLab's `!reference [job, key]`.
    fn visit_enum<A: EnumAccess<'de>>(self, tagged: A) -> Result<(), A::Error> {
        let (tag, value) = tagged.variant::<String>()?;
        self.take(32 + tag.len())?;
        value.newtype_variant_seed(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_yaml::Value;

    /// What is read is what serde_yaml makes of it, or refuses.
    #[test]
    fn it_reads_what_serde_yaml_reads() {
        for text in [
            "{ a: [1, -2, 3.5, true, null, ~, yes, 0x1f, 1_000, 18446744073709551615], 2: b }",
            "a: &x { b: [c, d] }\ne: *x\nf: |\n  two\n  lines\n",
            "a: 1\na: 2\n",
            "a: !reference [b, c]\nd: !tag { e: !other f }\n",
            "? [a]\n: b\n",
            "a: [b\n",
            "a: 1\n---\nb: 2\n",
            "a: *none\n",
            "&a [*a]",
            "",
        ] {
            let ours = from_str::<Value>(text).map_err(|e| e.to_string());
            let theirs = serde_yaml::from_str::<Value>(text).map_err(|e| e.to_string());
            assert_eq!(ours, theirs, "{text}");
        }
    }

    #[test]
    fn what_aliases_make_is_bounded() {
        let many = format!("a: &a [{}]\nb: [{}]\n", "x,".repeat(50_000), "*a,".repeat(50_000));
        let long = format!("a: &a {}\nb: [{}]\n", "x".repeat(200_000), "*a, ".repeat(100));
        let maps = format!("a: &a {}1{}\nb: [{}]\n", "{a: ".repeat(50), "}".repeat(50), "*a, ".repeat(1_000));
        let keys = format!("a: &a {}\nb: [{}]\n", "x".repeat(200_000), "{ *a : 1 }, ".repeat(100));
        let tags = format!("a: &a !t [{}]\nb: [{}]\n", "x,".repeat(50_000), "!t [*a],".repeat(20_000));
        for text in [many, long, maps, keys, tags] {
            let why = from_str::<Value>(&text).unwrap_err().to_string();
            assert!(why.contains("it comes to more than the 16 MiB of memory"), "{why}");
        }
        // As much as a file of the most that is read can write out itself.
        let written = format!("a: [{}]\n", "x,".repeat(127 * 1024));
        assert!(from_str::<Value>(&written).is_ok());
    }

    /// What a commit's other files weigh is taken from what is left to this one.
    #[test]
    fn a_file_weighs_beside_its_commit_s_others() {
        let text = format!("a: [{}]\n", "x,".repeat(100_000));
        let weight = weigh(&text, MAX_TOGETHER).unwrap();
        assert!(weigh(&text, weight).is_ok());
        let why = weigh(&text, weight - 1).unwrap_err();
        assert!(why.contains("with the commit's other pipeline files, it comes to more than the 64 MiB"), "{why}");
    }
}
