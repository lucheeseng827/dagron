//! One resource instance's change, attribute by attribute, as `plan` prints
//! it: `~ input = "a" -> "b"`. Nested values are flattened to paths
//! (`tags.Name`, `ingress[0].from_port`).
//!
//! Masked exactly where Terraform's own plan output masks: a value the plan
//! marks sensitive (`before_sensitive` / `after_sensitive`) is shown as
//! `(sensitive value)`, and one not known until apply (`after_unknown`) as
//! `(known after apply)`.
//!
//! That alone is not enough. A plan marks only what its provider and
//! configuration mark, and some marks are lost: `terraform_data`'s `output`
//! loses its input's, so `tofu plan` itself prints a sensitive variable there in
//! the clear (seen with OpenTofu 1.13.9). So an attribute *named* like a secret
//! (`password`, `token`, `private_key`, …, anywhere in its path) is masked too,
//! as `(sensitive value: by name)`. It is a net, not a proof: a secret under an
//! innocent name, or inside a longer string, is shown as `plan` shows it.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use serde::Serialize;
use serde_json::{Map, Value};

pub const SENSITIVE: &str = "(sensitive value)";
pub const UNKNOWN: &str = "(known after apply)";
/// Masked because of its name, not because the plan marked it.
pub const SECRET_NAMED: &str = "(sensitive value: by name)";
/// Matched against each path segment, lowercased; `-` counts as `_`.
const SECRET_WORDS: &[&str] = &[
    "password",
    "passwd",
    "passphrase",
    "secret",
    "token",
    "private_key",
    "privatekey",
    "credential",
    "api_key",
    "apikey",
    "access_key",
    "connection_string",
];
/// Longer values are cut here when shown; they are still compared whole.
const SHOW_MAX: usize = 300;

#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct Line {
    /// `+` added, `-` removed, `~` changed, ` ` unchanged (listed for an
    /// import only: there it is the object being adopted).
    pub op: &'static str,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// This change is why the resource is replaced (`replace_paths`).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub forces: bool,
}

/// What a leaf shows, and what it is compared by.
struct Leaf {
    show: String,
    raw: String,
    /// The leaf's path with the side's own list indexes, where its key is
    /// renumbered to pair it with the other side (`replace_paths` uses these);
    /// a leaf folded from several holds each of theirs.
    reals: Vec<String>,
}

fn is_true(v: Option<&Value>) -> bool {
    matches!(v, Some(Value::Bool(true)))
}

/// Whether a mask holds a `true` anywhere.
fn has_true(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Array(a)) => a.iter().any(|x| has_true(Some(x))),
        Some(Value::Object(o)) => o.values().any(|x| has_true(Some(x))),
        _ => false,
    }
}

fn key_path(prefix: &str, key: &str) -> String {
    let plain = key
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    match (prefix.is_empty(), plain) {
        (true, true) => key.to_string(),
        (false, true) => format!("{prefix}.{key}"),
        _ => format!("{prefix}[{}]", Value::from(key)),
    }
}

fn shown(v: &Value) -> String {
    let s = v.to_string();
    let n = s.chars().count();
    if n <= SHOW_MAX {
        s
    } else {
        let cut: String = s.chars().take(SHOW_MAX).collect();
        format!("{cut}… ({n} chars)")
    }
}

fn at_key<'a>(v: Option<&'a Value>, k: &str) -> Option<&'a Value> {
    v.and_then(|v| v.get(k))
}

fn at_index(v: Option<&Value>, i: usize) -> Option<&Value> {
    v.and_then(|v| v.get(i))
}

/// Above this many element pairs, a list's elements are paired by equal
/// value through a hash map, then only the longest run of pairs still in
/// order is kept (`in_order`), in O(m log m) rather than the ordered
/// match's O(n·m).
const MATCH_MAX: usize = 250_000;

/// For each element of `after`, the index it is shown at: the index of an
/// equal `before` element where one pairs with it, else a fresh one past the
/// end of `before`. Terraform writes a set as a JSON array in no promised
/// order, so `{A, B}` -> `{B, C}` may come as `[A, B]` and `[B, C]`; read by
/// position that is two changes, read by value it is `- A`, `+ C`. The plan
/// has no schema to tell a set from a list; for a list the same reading
/// says what was removed and what added. Pairs keep their order (the longest
/// common subsequence), so a moved element reads as removed and added.
fn pair(before: &[Value], after: &[Value], unk: Option<&Value>) -> Vec<usize> {
    let (n, m) = (before.len(), after.len());
    let known = |j: usize| !has_true(at_index(unk, j));
    let mut label = vec![usize::MAX; m];
    if n.saturating_mul(m) > MATCH_MAX {
        let mut free: HashMap<String, VecDeque<usize>> = HashMap::new();
        for (i, b) in before.iter().enumerate() {
            free.entry(b.to_string()).or_default().push_back(i);
        }
        for (j, a) in after.iter().enumerate().filter(|(j, _)| known(*j)) {
            if let Some(i) = free.get_mut(&a.to_string()).and_then(VecDeque::pop_front) {
                label[j] = i;
            }
        }
        in_order(&mut label);
    } else {
        lcs(before, after, &known, &mut label);
    }
    for (fresh, l) in (n..).zip(label.iter_mut().filter(|l| **l == usize::MAX)) {
        *l = fresh;
    }
    label
}

/// Keeps the longest strictly increasing run of paired labels and unpairs the
/// rest, so a moved element reads as removed and added, as the ordered match
/// reads it: a reordered list is not shown as unchanged.
fn in_order(label: &mut [usize]) {
    // Patience sorting: `tails[k]` is the index in `label` that ends the
    // best run of length k+1 found so far; `prev` links each to its run.
    let mut tails: Vec<usize> = Vec::new();
    let mut prev = vec![usize::MAX; label.len()];
    for j in (0..label.len()).filter(|&j| label[j] != usize::MAX) {
        let k = tails.partition_point(|&t| label[t] < label[j]);
        if k > 0 {
            prev[j] = tails[k - 1];
        }
        if k == tails.len() {
            tails.push(j);
        } else {
            tails[k] = j;
        }
    }
    let mut keep = vec![false; label.len()];
    let mut at = tails.last().copied().unwrap_or(usize::MAX);
    while at != usize::MAX {
        keep[at] = true;
        at = prev[at];
    }
    for (l, k) in label.iter_mut().zip(keep) {
        if !k {
            *l = usize::MAX;
        }
    }
}

/// Labels `after` elements in the longest common subsequence with `before`.
fn lcs(before: &[Value], after: &[Value], known: &dyn Fn(usize) -> bool, label: &mut [usize]) {
    let (n, m) = (before.len(), after.len());
    let same = |i: usize, j: usize| before[i] == after[j] && known(j);
    let mut len = vec![vec![0usize; m + 1]; n + 1];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            len[i][j] = if same(i, j) {
                len[i + 1][j + 1] + 1
            } else {
                len[i + 1][j].max(len[i][j + 1])
            };
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if same(i, j) {
            label[j] = i;
            i += 1;
            j += 1;
        } else if len[i + 1][j] >= len[i][j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
}

/// One side's flattened value: its leaves, and its objects and lists by path
/// as JSON (what a leaf on the other side at that path is compared with).
#[derive(Default)]
struct Side {
    leaves: BTreeMap<String, Leaf>,
    containers: BTreeMap<String, String>,
    /// Paths the plan marks sensitive as a whole on this side: everything
    /// under one is shown as a single masked value (`collapse`).
    regions: BTreeSet<String>,
}

/// Folds every leaf at or under each sensitive region, on both sides, into
/// one masked leaf at the region's path. A mark on a whole map hides its keys
/// as well as its values (they are paths here), the two sides of a change
/// line up whichever side marks it, and both are still compared by the whole
/// value. A side holding only a value not yet known shows that.
fn collapse(before: &mut Side, after: &mut Side) {
    let all: BTreeSet<String> = before.regions.union(&after.regions).cloned().collect();
    let tops: Vec<&String> = all
        .iter()
        .filter(|r| !all.iter().any(|o| o != *r && within(r, o)))
        .collect();
    for at in tops {
        for side in [&mut *before, &mut *after] {
            let held: Vec<(String, Leaf)> = side
                .leaves
                .keys()
                .filter(|p| within(p, at))
                .cloned()
                .collect::<Vec<_>>()
                .into_iter()
                .filter_map(|p| side.leaves.remove(&p).map(|l| (p, l)))
                .collect();
            if held.is_empty() {
                continue;
            }
            let show = if held.iter().all(|(_, l)| l.show == UNKNOWN) {
                UNKNOWN
            } else {
                SENSITIVE
            };
            let raw = held
                .iter()
                .map(|(p, l)| format!("{}={}", &p[at.len()..], l.raw))
                .collect::<Vec<_>>()
                .join("\n");
            let reals = held.into_iter().flat_map(|(_, l)| l.reals).collect();
            side.leaves.insert(
                at.clone(),
                Leaf {
                    show: show.into(),
                    raw,
                    reals,
                },
            );
        }
    }
}

/// Every leaf under `v`, with the masks laid over it. `sens` and `unk` have
/// `v`'s shape, or are `true` where the whole subtree is masked; a sensitive
/// subtree is still walked, its leaves masked, so the two sides of a change
/// have the same paths whatever each side marks. `other` is the other side's
/// value at this path (for `after` only), which lists are paired against.
#[allow(clippy::too_many_arguments)]
fn flatten(
    v: Option<&Value>,
    sens: Option<&Value>,
    unk: Option<&Value>,
    other: Option<&Value>,
    masked: bool,
    path: String,
    real: String,
    out: &mut Side,
) {
    if is_true(sens) {
        out.regions.insert(path.clone());
    }
    let masked = masked || is_true(sens);
    if is_true(unk) {
        // A mark below a value not yet known is still a secret's place: what
        // it replaces is masked (`collapse`).
        if has_true(sens) {
            out.regions.insert(path.clone());
        }
        out.leaves.insert(
            path,
            Leaf {
                show: UNKNOWN.into(),
                raw: UNKNOWN.into(),
                reals: vec![real],
            },
        );
        return;
    }
    let leaf = |show: &str, raw: String| Leaf {
        show: if masked {
            SENSITIVE.into()
        } else {
            show.into()
        },
        raw,
        reals: vec![real.clone()],
    };
    let (vo, uo) = (v.and_then(Value::as_object), unk.and_then(Value::as_object));
    if vo.is_some() || uo.is_some() {
        // An attribute not known until apply is in `after_unknown` alone.
        let keys: BTreeSet<&String> = vo
            .into_iter()
            .flatten()
            .chain(uo.into_iter().flatten())
            .map(|(k, _)| k)
            .collect();
        if let Some(v) = v.filter(|v| v.is_object()) {
            out.containers.insert(path.clone(), v.to_string());
        }
        // An empty mask beside a null (`after_unknown: {}` on a delete) is no value.
        if keys.is_empty() {
            if vo.is_some() {
                out.leaves.insert(path, leaf("{}", "{}".into()));
            }
            return;
        }
        for k in keys {
            let child = |x| at_key(x, k);
            flatten(
                child(v),
                child(sens),
                child(unk),
                child(other),
                masked,
                key_path(&path, k),
                key_path(&real, k),
                out,
            );
        }
        return;
    }
    let (va, ua) = (v.and_then(Value::as_array), unk.and_then(Value::as_array));
    if va.is_some() || ua.is_some() {
        if let Some(v) = v.filter(|v| v.is_array()) {
            out.containers.insert(path.clone(), v.to_string());
        }
        // An element marked on its own masks the whole list: paired by value,
        // a marked element and the one shown in its place on the other side
        // need not share an index.
        if has_true(sens) {
            out.regions.insert(path.clone());
        }
        let n = va.map_or(0, Vec::len).max(ua.map_or(0, Vec::len));
        if n == 0 {
            if va.is_some() {
                out.leaves.insert(path, leaf("[]", "[]".into()));
            }
            return;
        }
        let labels = match (va, other.and_then(Value::as_array)) {
            (Some(va), Some(oa)) if va.len() == n => pair(oa, va, unk),
            _ => (0..n).collect(),
        };
        for (i, label) in labels.into_iter().enumerate() {
            let child = |x| at_index(x, i);
            flatten(
                child(v),
                child(sens),
                child(unk),
                at_index(other, label),
                masked,
                format!("{path}[{label}]"),
                format!("{real}[{i}]"),
                out,
            );
        }
        return;
    }
    // Null is unset: Terraform does not print it, and neither does this.
    if let Some(v) = v.filter(|v| !v.is_null()) {
        out.leaves.insert(path, leaf(&shown(v), v.to_string()));
    }
}

/// Where one side has a single leaf at a path and the other has leaves below
/// it (a value unknown until apply beside the object it replaces, or a value
/// that changed type), the other side's leaves are folded into one at that
/// path, so the change reads as one line rather than as removals and
/// additions nobody confirmed. The folded leaf is masked if any of the
/// leaves it holds was.
fn fold_under_leaves(this: &mut Side, other: &Side) {
    for at in other.leaves.keys() {
        let below: Vec<String> = this
            .leaves
            .range::<String, _>(at.clone()..)
            .map(|(p, _)| p)
            .take_while(|p| p.starts_with(at.as_str()))
            .filter(|p| *p != at && within(p, at))
            .cloned()
            .collect();
        if below.is_empty() {
            continue;
        }
        let held: Vec<Leaf> = below.iter().filter_map(|p| this.leaves.remove(p)).collect();
        let json = this.containers.get(at).cloned().unwrap_or_default();
        let any = |s: &str| held.iter().any(|l| l.show == s);
        let show = if any(SENSITIVE) {
            SENSITIVE.to_string()
        } else if any(SECRET_NAMED) {
            SECRET_NAMED.to_string()
        } else if any(UNKNOWN) {
            UNKNOWN.to_string()
        } else {
            shown(&serde_json::from_str(&json).unwrap_or(Value::Null))
        };
        let raw = if any(UNKNOWN) {
            format!("{json}?")
        } else {
            json
        };
        let reals = held.into_iter().flat_map(|l| l.reals).collect();
        this.leaves.insert(at.clone(), Leaf { show, raw, reals });
    }
}

fn named_secret(path: &str) -> bool {
    path.split(['.', '[', ']', '"'])
        .map(|seg| seg.to_ascii_lowercase().replace('-', "_"))
        .any(|seg| SECRET_WORDS.iter().any(|w| seg.contains(w)))
}

/// Lays the name mask over leaves the plan's own masks left shown. What they
/// are compared by is kept, so a rotated secret still reads as changed.
fn mask_named(leaves: &mut BTreeMap<String, Leaf>) {
    for (path, leaf) in leaves.iter_mut() {
        if leaf.show != SENSITIVE && leaf.show != UNKNOWN && named_secret(path) {
            leaf.show = SECRET_NAMED.into();
        }
    }
}

/// Whether `path` is `at` or inside it (`at` is a parent object or list).
fn within(path: &str, at: &str) -> bool {
    at.is_empty()
        || path == at
        || path
            .strip_prefix(at)
            .is_some_and(|rest| rest.starts_with(['.', '[']))
}

/// Masks in `leaves` what `other` masks as sensitive at the same path, above
/// it or below it. `plan` masks a value whose before *or* after is sensitive:
/// a value marked sensitive only now held the same secret before, and a mark
/// on a whole object on one side covers the leaves the other side was split
/// into. What they are compared by is kept.
fn mask_across(leaves: &mut BTreeMap<String, Leaf>, other: &BTreeMap<String, Leaf>) {
    let marked: Vec<&String> = other
        .iter()
        .filter(|(_, l)| l.show == SENSITIVE)
        .map(|(p, _)| p)
        .collect();
    for (path, leaf) in leaves.iter_mut() {
        // A value not known until apply shows nothing to hide.
        if leaf.show != SENSITIVE
            && leaf.show != UNKNOWN
            && marked.iter().any(|m| within(path, m) || within(m, path))
        {
            leaf.show = SENSITIVE.into();
        }
    }
}

/// `replace_paths` entries, each a list of keys and indexes, as paths.
fn forcing(replace_paths: Option<&Value>) -> Vec<String> {
    replace_paths
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_array)
        .map(|steps| {
            steps.iter().fold(String::new(), |p, s| match s {
                Value::Number(i) => format!("{p}[{i}]"),
                Value::String(k) => key_path(&p, k),
                _ => p,
            })
        })
        .collect()
}

/// Masks both sides: each by what the other masks (`mask_across`), then by
/// name.
fn mask(before: &mut Side, after: &mut Side) {
    mask_across(&mut before.leaves, &after.leaves);
    mask_across(&mut after.leaves, &before.leaves);
    mask_named(&mut before.leaves);
    mask_named(&mut after.leaves);
}

/// The change's lines, and how many unchanged attributes were left out.
pub fn lines(change: &Map<String, Value>, action: &str) -> (Vec<Line>, usize) {
    let field = |k: &str| change.get(k);
    let (mut before, mut after) = (Side::default(), Side::default());
    flatten(
        field("before"),
        field("before_sensitive"),
        None,
        None,
        false,
        String::new(),
        String::new(),
        &mut before,
    );
    flatten(
        field("after"),
        field("after_sensitive"),
        field("after_unknown"),
        field("before"),
        false,
        String::new(),
        String::new(),
        &mut after,
    );
    collapse(&mut before, &mut after);
    // Masked before folding, so a fold knows which of its leaves were secret;
    // again after, for the leaves the folds made.
    mask(&mut before, &mut after);
    fold_under_leaves(&mut before, &after);
    fold_under_leaves(&mut after, &before);
    mask(&mut before, &mut after);
    let forces = forcing(field("replace_paths"));
    let forced = |path: &str| {
        forces.iter().any(|f| {
            path == f
                || path
                    .strip_prefix(f.as_str())
                    .is_some_and(|rest| rest.starts_with(['.', '[']))
        })
    };

    let mut out = Vec::new();
    let mut hidden = 0;
    let paths: BTreeSet<&String> = before.leaves.keys().chain(after.leaves.keys()).collect();
    for path in paths {
        let (b, a) = (before.leaves.get(path), after.leaves.get(path));
        let op = match (b, a) {
            (Some(b), Some(a)) if b.raw == a.raw => {
                if action != "import" {
                    hidden += 1;
                    continue;
                }
                " "
            }
            (Some(_), Some(_)) => "~",
            (None, Some(_)) => "+",
            (Some(_), None) => "-",
            (None, None) => continue,
        };
        out.push(Line {
            op,
            path: if path.is_empty() {
                "(value)".into()
            } else {
                path.clone()
            },
            before: b.filter(|_| op != "+").map(|l| l.show.clone()),
            after: a.filter(|_| op != "-" && op != " ").map(|l| l.show.clone()),
            // `replace_paths` names the after value's own indexes.
            forces: forced(path) || a.is_some_and(|a| a.reals.iter().any(|r| forced(r))),
        });
    }
    (out, hidden)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn show(change: Value, action: &str) -> Vec<String> {
        let (lines, hidden) = lines(change.as_object().unwrap(), action);
        let mut out: Vec<String> = lines
            .iter()
            .map(|l| {
                let v = match (&l.before, &l.after) {
                    (Some(b), Some(a)) => format!("{b} -> {a}"),
                    (Some(v), None) | (None, Some(v)) => v.clone(),
                    (None, None) => String::new(),
                };
                format!(
                    "{} {} = {v}{}",
                    l.op,
                    l.path,
                    if l.forces {
                        " # forces replacement"
                    } else {
                        ""
                    }
                )
            })
            .collect();
        if hidden > 0 {
            out.push(format!("# {hidden} unchanged hidden"));
        }
        out
    }

    #[test]
    fn an_update_shows_what_changed_and_counts_the_rest() {
        let c = json!({
            "before": { "id": "i-1", "ami": "ami-a", "tags": { "Name": "web", "env": "dev" }, "ports": [80, 443], "gone": "x" },
            "after": { "id": "i-1", "ami": "ami-b", "tags": { "Name": "web", "env": "prod", "team": "core" }, "ports": [80], "gone": null },
            "after_unknown": { "arn": true },
            "before_sensitive": {}, "after_sensitive": {}
        });
        assert_eq!(
            show(c, "update"),
            [
                "~ ami = \"ami-a\" -> \"ami-b\"",
                "+ arn = (known after apply)",
                "- gone = \"x\"",
                "- ports[1] = 443",
                "~ tags.env = \"dev\" -> \"prod\"",
                "+ tags.team = \"core\"",
                "# 3 unchanged hidden",
            ]
        );
    }

    #[test]
    fn sensitive_values_are_masked_but_still_compared() {
        let c = json!({
            "before": { "password": "hunter2", "user": "admin", "conn": { "token": "old-secret" } },
            "after": { "password": "hunter3", "user": "admin", "conn": { "token": "old-secret" } },
            "before_sensitive": { "password": true, "conn": { "token": true } },
            "after_sensitive": { "password": true, "conn": { "token": true } },
            "after_unknown": {}
        });
        let shown = show(c.clone(), "update");
        assert_eq!(
            shown,
            [
                "~ password = (sensitive value) -> (sensitive value)",
                "# 2 unchanged hidden"
            ]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(
            !json.contains("hunter") && !json.contains("old-secret"),
            "{json}"
        );
    }

    /// A value marked sensitive on one side only is masked on both, as `plan`
    /// masks it: one marked only now (`sensitive = true` added to the variable
    /// that already held it) was the same secret before. A mark on a whole
    /// object makes it one masked value on both sides, as `plan` prints it.
    #[test]
    fn a_value_sensitive_on_either_side_is_masked_on_both() {
        let c = json!({
            "before": { "dsn": "postgres://app:hunter2@db/app", "conn": { "host": "db", "pw": "old-pw-1" } },
            "after": { "dsn": "postgres://app:hunter3@db/app", "conn": { "host": "db", "pw": "new-pw-2" } },
            "before_sensitive": { "conn": true },
            "after_sensitive": { "dsn": true },
            "after_unknown": {}
        });
        assert_eq!(
            show(c.clone(), "update"),
            [
                // The mark on all of `conn` before covers it after too.
                "~ conn = (sensitive value) -> (sensitive value)",
                "~ dsn = (sensitive value) -> (sensitive value)",
            ]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(!json.contains("hunter") && !json.contains("-pw-"), "{json}");
    }

    /// Identical objects whose sides are marked differently are unchanged, not
    /// one removed whole and the other added leaf by leaf.
    #[test]
    fn the_same_object_marked_differently_is_unchanged() {
        let c = json!({
            "before": { "conn": { "host": "db", "port": 5432 }, "n": 1 },
            "after": { "conn": { "host": "db", "port": 5432 }, "n": 2 },
            "before_sensitive": { "conn": true },
            "after_sensitive": {},
            "after_unknown": {}
        });
        assert_eq!(show(c, "update"), ["~ n = 1 -> 2", "# 1 unchanged hidden"]);
    }

    /// A map marked sensitive as a whole hides its keys too: they would be
    /// the lines' paths.
    #[test]
    fn a_sensitive_map_hides_its_keys() {
        let c = json!({
            "before": { "env": { "sk_live_123": "a" } },
            "after": { "env": { "sk_live_456": "a" } },
            "before_sensitive": { "env": true },
            "after_sensitive": { "env": true },
            "after_unknown": {}
        });
        assert_eq!(
            show(c.clone(), "update"),
            ["~ env = (sensitive value) -> (sensitive value)"]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(!json.contains("sk_live"), "{json}");
    }

    /// Paired by value, a marked list element and the one shown in its place
    /// need not share an index: a mark on any element masks the whole list.
    #[test]
    fn a_list_element_marked_on_one_side_masks_its_replacement() {
        let c = json!({
            "before": { "items": ["old-credential"] },
            "after": { "items": ["new-credential"] },
            "before_sensitive": { "items": [true] },
            "after_sensitive": { "items": [false] },
            "after_unknown": {}
        });
        assert_eq!(
            show(c.clone(), "update"),
            ["~ items = (sensitive value) -> (sensitive value)"]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(!json.contains("credential"), "{json}");
    }

    /// A value not known until apply whose mark covers part of it: what it
    /// replaces is masked, though the before side marks nothing.
    #[test]
    fn an_unknown_marked_inside_masks_what_it_replaces() {
        let c = json!({
            "before": { "output": { "key": "s3cr3t", "n": 1 } },
            "after": {},
            "before_sensitive": {},
            "after_sensitive": { "output": { "key": true } },
            "after_unknown": { "output": true }
        });
        assert_eq!(
            show(c.clone(), "update"),
            ["~ output = (sensitive value) -> (known after apply)"]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(!json.contains("s3cr3t"), "{json}");
    }

    /// A list too large for the ordered match is still paired by value, and
    /// still in order: a member moved reads as removed and added, as in a
    /// small list, never as unchanged.
    #[test]
    fn a_large_list_is_paired_by_value_in_order() {
        let b: Vec<Value> = (0..600).map(|i| json!(format!("m{i}"))).collect();
        let mut a = b.clone();
        a.rotate_left(1);
        a[599] = json!("new");
        let c = json!({ "before": { "s": b }, "after": { "s": a }, "after_unknown": {} });
        assert_eq!(
            show(c, "update"),
            [
                "- s[0] = \"m0\"",
                "+ s[600] = \"new\"",
                "# 599 unchanged hidden"
            ]
        );
        // The same members, one moved: not hidden as unchanged.
        let b: Vec<Value> = (0..600).map(|i| json!(format!("m{i}"))).collect();
        let mut a = b.clone();
        a.rotate_left(1);
        let c = json!({ "before": { "s": b }, "after": { "s": a }, "after_unknown": {} });
        assert_eq!(
            show(c, "update"),
            [
                "- s[0] = \"m0\"",
                "+ s[600] = \"m0\"",
                "# 599 unchanged hidden"
            ]
        );
    }

    /// A folded value forces replacement if any path it holds does, not only
    /// its first.
    #[test]
    fn a_folded_value_forces_if_any_of_its_paths_does() {
        let c = json!({
            "before": { "output": "x" },
            "after": { "output": { "a": 1, "z": 2 } },
            "after_unknown": {},
            "replace_paths": [["output", "z"]]
        });
        assert_eq!(
            show(c, "update"),
            ["~ output = \"x\" -> {\"a\":1,\"z\":2} # forces replacement"]
        );
    }

    /// A value not known until apply, beside the object it replaces: one line,
    /// not the object's leaves removed and the value added.
    #[test]
    fn an_unknown_value_pairs_with_the_object_it_replaces() {
        let c = json!({
            "before": { "output": { "engine": "pg16", "size": 2 } },
            "after": {},
            "after_unknown": { "output": true }
        });
        assert_eq!(
            show(c, "update"),
            ["~ output = {\"engine\":\"pg16\",\"size\":2} -> (known after apply)"]
        );
    }

    /// A set arrives as a JSON array in no promised order: its members are
    /// paired by value, not by index. `{A, B}` -> `{B, C}` is `- A`, `+ C`.
    #[test]
    fn list_and_set_members_are_paired_by_value() {
        let c = json!({
            "before": { "ingress": [ { "port": 22 }, { "port": 443 } ] },
            "after": { "ingress": [ { "port": 443 }, { "port": 8443 } ] },
            "after_unknown": {},
            "replace_paths": [["ingress", 1, "port"]]
        });
        assert_eq!(
            show(c, "update"),
            [
                "- ingress[0].port = 22",
                // Shown past the end of `before`, so it never pairs with a
                // removed member; `replace_paths` names its own index, 1.
                "+ ingress[2].port = 8443 # forces replacement",
                "# 1 unchanged hidden"
            ]
        );
    }

    /// OpenTofu 1.13.9, `terraform_data.db`: `input.password` is marked, and the
    /// same value in `output` is not. `tofu plan` prints it; this must not.
    #[test]
    fn a_secret_the_plan_left_unmarked_is_masked_by_its_name() {
        let c = json!({
            "before": { "input": { "password": "hunter2", "engine": "pg16" }, "output": { "password": "hunter2", "engine": "pg16" },
                        "conn": { "Private-Key": "k", "token_ttl": 60 } },
            "after": { "input": { "password": "hunter3", "engine": "pg16" }, "conn": { "Private-Key": "k", "token_ttl": 90 } },
            "before_sensitive": { "input": { "password": true } },
            "after_sensitive": { "input": { "password": true } },
            "after_unknown": { "output": true }
        });
        let shown = show(c.clone(), "update");
        assert_eq!(
            shown,
            [
                "~ conn.token_ttl = (sensitive value: by name) -> (sensitive value: by name)",
                "~ input.password = (sensitive value) -> (sensitive value)",
                // One line for the unknown value and the object it replaces, the
                // object masked because it holds a field named like a secret.
                "~ output = (sensitive value: by name) -> (known after apply)",
                "# 2 unchanged hidden",
            ]
        );
        let json = serde_json::to_string(&lines(c.as_object().unwrap(), "update").0).unwrap();
        assert!(!json.contains("hunter"), "{json}");
    }

    #[test]
    fn a_replace_names_the_attribute_that_forces_it() {
        let c = json!({
            "before": { "id": "a", "triggers_replace": null, "input": "x" },
            "after": { "triggers_replace": "v2", "input": "x" },
            "after_unknown": { "id": true },
            "replace_paths": [["triggers_replace"]]
        });
        assert_eq!(
            show(c, "replace"),
            [
                "~ id = \"a\" -> (known after apply)",
                "+ triggers_replace = \"v2\" # forces replacement",
                "# 1 unchanged hidden",
            ]
        );
    }

    #[test]
    fn an_import_lists_the_object_it_adopts() {
        let o = json!({ "id": "p-9hUg", "byte_length": 4, "keepers": null });
        let c = json!({ "before": o, "after": o, "after_unknown": {}, "importing": { "id": "p-9hUg" } });
        assert_eq!(
            show(c, "import"),
            ["  byte_length = 4", "  id = \"p-9hUg\""]
        );
    }

    #[test]
    fn a_create_and_a_delete_are_all_added_and_all_removed() {
        let c = json!({ "before": null, "after": { "n": 1, "m": {} }, "after_unknown": { "id": true } });
        assert_eq!(
            show(c, "create"),
            ["+ id = (known after apply)", "+ m = {}", "+ n = 1"]
        );
        // What a real delete carries: an empty `after_unknown` beside the null.
        let c = json!({ "before": { "n": 1, "l": [] }, "after": null, "after_unknown": {} });
        assert_eq!(show(c, "delete"), ["- l = []", "- n = 1"]);
    }

    #[test]
    fn odd_keys_are_quoted_and_long_values_cut() {
        let long = "x".repeat(400);
        let c = json!({ "before": null, "after": { "tags": { "kubernetes.io/role": long } }, "after_unknown": {} });
        let (l, _) = lines(c.as_object().unwrap(), "create");
        assert_eq!(l[0].path, "tags[\"kubernetes.io/role\"]");
        assert!(l[0].after.as_deref().unwrap().ends_with("… (402 chars)"));
    }
}
