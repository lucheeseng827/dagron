//! The `when:` references the API's submit path validates.
//!
//! The `{{ }}` substitution and `when:` evaluation it once mirrored from
//! `dagron-core::expand` went with the submit path's own spec preparation:
//! a run is now built by the engine's parser (#720), which does both. What is
//! left is the one question validation asks of a condition: which tasks'
//! output it waits for (`{{ tasks.<name>.output }}`, the runtime form).

/// Task names referenced as `{{ tasks.<name>.output }}` — the runtime-gate form.
pub fn when_output_refs(cond: &str) -> Vec<String> {
    let mut refs = Vec::new();
    let mut rest = cond;
    while let Some(start) = rest.find("{{") {
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else { break };
        let key = after[..end].trim();
        if let Some(name) = key.strip_prefix("tasks.").and_then(|k| k.strip_suffix(".output")) {
            if !name.is_empty() && !refs.iter().any(|r| r == name) {
                refs.push(name.to_string());
            }
        }
        rest = &after[end + 2..];
    }
    refs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_refs_extracted() {
        assert_eq!(when_output_refs("{{ tasks.check.output }} == deploy"), vec!["check"]);
        assert!(when_output_refs("{{ env.X }} == 1").is_empty());
    }
}
