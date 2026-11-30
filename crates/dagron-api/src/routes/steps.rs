//! `GET /api/steps` and `POST /api/steps/check`: the steps dagron knows
//! (`step: csv-clean`), for the console's Clean CSV block and task panel.
//!
//! The list carries each step's recipe schema, from which the console draws
//! its step reference. The check runs a `with:` through the step's own rules
//! (`dagron_core::steps::check`, what saving the workflow runs), so the panel
//! can say what is wrong with a recipe before the workflow is saved, in the
//! words saving would use.

use axum::Json;
use serde::{Deserialize, Serialize};

use crate::auth::AuthUser;

pub async fn list_steps(_auth: AuthUser) -> Json<Vec<dagron_core::steps::StepInfo>> {
    Json(dagron_core::steps::catalog())
}

#[derive(Debug, Deserialize)]
pub struct CheckBody {
    pub step: String,
    #[serde(default, rename = "with")]
    pub with: Option<serde_json::Value>,
}

/// The verdict: always 200, since a `with:` that does not check is the answer,
/// not a bad request.
#[derive(Debug, Serialize, PartialEq)]
pub struct Checked {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub fn verdict(body: &CheckBody) -> Checked {
    match dagron_core::steps::check(&body.step, body.with.as_ref()) {
        Ok(()) => Checked { ok: true, error: None },
        Err(e) => Checked { ok: false, error: Some(e) },
    }
}

pub async fn check_step(_auth: AuthUser, Json(body): Json<CheckBody>) -> Json<Checked> {
    Json(verdict(&body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn the_check_says_what_saving_would() {
        let body = |with| CheckBody { step: "csv-clean".into(), with: Some(with) };
        let ok = verdict(&body(json!({"input": "a", "output": "b", "recipe": "- dedupe: [id]"})));
        assert_eq!(ok, Checked { ok: true, error: None });
        let bad = verdict(&body(json!({"input": "a", "output": "b", "recipe": "- dedup: [id]"})));
        assert!(!bad.ok);
        assert!(bad.error.unwrap().starts_with("with.recipe step 1: unknown step \"dedup\""));
        let unknown = verdict(&CheckBody { step: "csv-clena".into(), with: None });
        assert!(unknown.error.unwrap().contains("unknown step 'csv-clena'"));
    }
}
