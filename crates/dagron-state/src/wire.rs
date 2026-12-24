//! The planner's frozen JSON wire contract, as dagron reads it.
//!
//! These types mirror the planner's `freshet-embed::PlanResponse` — the single
//! JSON funnel every planner binding (C-ABI, WASM, Python, CLI) marshals through.
//! They are **deliberately duplicated** rather than imported: `crates/` is mirrored
//! to the public dagron repo, where the planner's source does not exist, and the
//! whole point of the planner is that it is embeddable by orchestrators that are
//! not dagron.
//!
//! Duplication needs a guard. Upstream has one for free — `freshet-embed` converts
//! via an exhaustive, no-wildcard match, so adding a `BackfillReason` variant fails
//! to compile until the contract is updated. This side has no compiler link to
//! upstream, so it is guarded instead by [`WIRE_CONTRACT_VERSION`] and the
//! golden-JSON fixture in `tests/wire_contract.rs`. A contract change must touch
//! both halves.
//!
//! Only the *response* half is mirrored. dagron never builds a `PlanRequest` — it
//! receives a plan someone else computed. That asymmetry is the wire coupling
//! working as intended.
//!
//! ## Versions
//!
//! * **v1** — `name` / `reason` / `unit`. Execution edges had to be guessed from
//!   the single-cause `reason`, which is under-constrained (see [`crate::compile`]).
//! * **v2** — adds [`PlanModel::depends_on`], the planner's own plan-restricted
//!   edge set. Additive and backward compatible: a v1 payload still parses, and a
//!   v2 consumer falls back for it.
//! * **v3** — adds [`PlanModel::replace`], what the rebuild does to the relation.
//! * **v4** — adds [`PlanModel::sql`], the statements that perform it, present when
//!   the planner was asked to render a dialect. This crate carries them onto the
//!   task — as `{{ sql }}` / `{{ dialect }}` and in the task's recorded input — and
//!   never writes, edits or interprets SQL itself.
//! * **v5** — adds `cost.unpruned_millicu` to the planner's opt-in effort map. This
//!   crate does not mirror `cost`, so a v5 plan parses exactly as a v4 one did; the
//!   version moves so the two ends name the same revision.
//! * **v6** — adds [`PlanResponse::cold`], on a plan made with no committed state to
//!   diff against. A v5 plan parses with it `false`.
//! * **v7** — adds `costs` to the planner's request and `cost.measured`, the effort
//!   map priced in the team's own unit from the runs it records. This crate does not
//!   mirror `cost`, so a v7 plan parses exactly as a v6 one did, as at v5.
//! * **v8** — adds [`PlanResponse::warnings`]: a table one edit from a model or
//!   source, planned as external. A plan with one waits for a person whatever the
//!   target's `auto_approve`, and the explanation says each before the table. A v7
//!   plan parses with none, and compiles as it did.
//! * **v9** — adds `volatile_functions` to the planner's request: the project's own
//!   functions whose result changes on every call. The response is v8's, so a v9 plan
//!   parses exactly as a v8 one did; the version moves so the two ends name the same
//!   revision.
//! * **v10** — adds `set_returning_functions` to the planner's request: the project's
//!   own functions that return rows. The response is v8's still, so a v10 plan parses
//!   exactly as a v8 one did.
//! * **v11** — adds `changed_columns` (every column of a model the plan moves) and
//!   `owed` (rebuilt because the ledger owes it partitions) to each model. This crate
//!   does not mirror them, so a v11 plan parses, compiles and explains as a v10 one
//!   did.
//! * **v12** — adds `scalar_functions` and `schema` (the schema the models are built
//!   in) to the planner's request, and a second kind of warning, `unknown_function`:
//!   a call in a select list to a function the planner neither has built in nor was
//!   told about, read as returning one value. It names the function in
//!   [`PlanWarning::function`]. A plan with one waits for a person, as a plan with any
//!   warning does; a v11 plan parses with none.

use serde::{Deserialize, Serialize};

/// The contract revision this crate reads. Bump when a field or variant changes,
/// and update the golden fixture in the same commit.
pub const WIRE_CONTRACT_VERSION: &str = "planner-embed/12";

/// A planner result: the minimal, topologically-ordered set of models to rebuild.
///
/// `next_state` is carried opaquely as raw JSON. dagron has no business
/// interpreting fingerprints or watermarks — it hands the snapshot back to
/// whoever owns the state backend after a successful run, and a structural mirror
/// of it here would be a second place to keep in sync for no gain.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PlanResponse {
    #[serde(default)]
    pub models: Vec<PlanModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_state: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<PlanError>,
    /// The planner made this plan with no committed state to diff against: a cold
    /// plan (contract v6). Every model is `directly_changed` because nothing says
    /// it was built before, so the plan rebuilds the project, not a change to it.
    ///
    /// The planner's word, and only the planner can give it: from here a cold plan
    /// and a change that really touched every model look the same. It holds a plan
    /// for a reviewer whatever the target's `auto_approve`
    /// ([`crate::verdict::decide`]), and the explanation says it first. Absent — a
    /// warm plan, or one from a planner before v6 — it is `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cold: bool,
    /// What the planner warns of in the project (contract v8): each table a model
    /// reads that is one edit from a model or source, planned as external because
    /// nothing declared it. Most likely a typo, which cost that model its edge to the
    /// one it meant.
    ///
    /// A warning can be about a model this plan does not rebuild, and that is the
    /// case that matters most: the model that should have rebuilt with its upstream
    /// is missing from the plan, which nothing in the plan's models shows. So a
    /// warning holds a plan for a reviewer whatever the target's `auto_approve`
    /// ([`crate::verdict::decide`]; a plan that rebuilds nothing applies nothing, and
    /// only says them), and the explanation says each one before the table. Absent — no warning, or a planner before v8 — it is empty, and is not
    /// written back.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<PlanWarning>,
}

/// One of the planner's warnings (contract v8). Mirrors the planner's `WireWarning`.
///
/// A warning is there to be shown, so one of a kind this crate does not know is held
/// and explained like the rest, not refused: `code` is a string, not an enum, and
/// only `code` and `message` are required. `message` is the sentence to show (see
/// [`Self::sentence`]). `model` is the model it is about. `table` and `candidates`
/// are `undeclared_table`'s: the table as the model's SQL writes it, and the models
/// and sources one edit from it, closest first. `function` is `unknown_function`'s
/// (contract v12): the function as the SQL calls it. A field a kind does not have
/// reads as empty and is not written back.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct PlanWarning {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub table: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub candidates: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub function: String,
}

impl PlanWarning {
    /// The message on one line, its whitespace collapsed. It quotes a table as the
    /// model's SQL writes it, and a quoted name can hold a newline: shown as it is, it
    /// would end the line it is said on (the explanation's blockquote, a job's log)
    /// and start one of its own.
    pub fn sentence(&self) -> String {
        self.message.split_whitespace().collect::<Vec<_>>().join(" ")
    }
}

/// One model in the plan: what to rebuild, why, at what granularity, and what it
/// must wait for.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PlanModel {
    pub name: String,
    pub reason: Reason,
    pub unit: Unit,
    /// Upstream models this plan also rebuilds, already narrowed to plan members
    /// by the planner. Added in contract v2.
    ///
    /// `Option`, not `Vec`, and that distinction is load-bearing: `None` means the
    /// producer predates the field (v1) and edges must be derived some other way;
    /// `Some([])` is a v2 producer stating authoritatively that this model waits
    /// for nothing. Collapsing the two would silently downgrade every v2 plan
    /// whose first model happens to be a root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<Vec<String>>,
    /// What this rebuild does to the target relation. Added in contract v3.
    ///
    /// A plain `Option`, unlike [`Self::depends_on`], and the asymmetry is
    /// deliberate rather than an oversight. There, absence had to be
    /// distinguishable from emptiness because "waits for nothing" and "cannot
    /// tell you what it waits for" demand opposite handling. Here both readings
    /// of `None` — a v2 producer that cannot say, and a v3 producer whose model
    /// declared nothing — mean the same thing to this crate: apply no
    /// replace-specific behaviour. Nothing downstream would branch on the
    /// difference, so encoding one would be ceremony.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace: Option<Replace>,
    /// The SQL that performs this model's rebuild. Added in contract v4.
    ///
    /// A plain `Option`, like `replace`: absent means the caller did not ask the
    /// planner for a dialect, whichever version produced the plan. The planner
    /// renders all-or-nothing, so a v4 plan that has it has it on every model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<Sql>,
}

/// A model's rebuild as SQL: statements to run **in order, on one session**.
///
/// Mirrors the planner's `WireSql`. Opaque here in every way that matters: dagron
/// does not know which warehouse a task's command talks to, so it neither checks the
/// dialect nor splits, joins or edits a statement beyond the placeholder join in
/// [`crate::compile`].
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Sql {
    /// `postgres` | `snowflake` | `bigquery` | `databricks` | `redshift`, as the planner spells it.
    pub dialect: String,
    /// No trailing `;` on any of them.
    pub statements: Vec<String>,
    /// Whether the statements are all-or-nothing when run as above. `false` means a
    /// failure part-way can leave the relation half-written — surfaced by `explain`.
    pub atomic: bool,
}

impl Sql {
    /// The statements as one script, `;`-separated — what `{{ sql }}` expands to.
    ///
    /// A single statement is returned exactly as the planner rendered it, so a
    /// one-statement executor (dagron-step-sql's `exec` mode) gets precisely one
    /// statement. Several are joined for a script runner (its `script` mode).
    pub fn script(&self) -> String {
        match self.statements.as_slice() {
            [one] => one.clone(),
            many => many.iter().map(|s| format!("{s};")).collect::<Vec<_>>().join("\n"),
        }
    }
}

/// How a rebuild's rows reach the target relation.
///
/// Mirrors the planner's resolved replace op. This crate does **not** render it:
/// turning `insert_overwrite` into a statement is engine-specific, and dagron has
/// no idea which warehouse is on the other end of a task's command. What it does
/// is carry the facts onto the task — as `input`, and as template placeholders —
/// so the operator's own command can act on them.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Replace {
    pub strategy: ReplaceStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_column: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unique_key: Vec<String>,
    pub target: ReplaceTarget,
    /// Present when the planner could not honour the declared strategy and
    /// widened to a full refresh. Surfaced prominently by `explain`: it is the
    /// difference between rewriting two partitions and rewriting the table, and
    /// a reviewer should never have to infer it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub widened: Option<Widening>,
}

/// The replacement semantics, named as the warehouses name them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplaceStrategy {
    InsertOverwrite,
    DeleteInsert,
    Merge,
    ReplaceWhere,
    FullRefresh,
}

impl ReplaceStrategy {
    /// The token substituted for `{{ replace }}` — the same spelling the config
    /// used, so an operator's command and their declaration read alike.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InsertOverwrite => "insert_overwrite",
            Self::DeleteInsert => "delete_insert",
            Self::Merge => "merge",
            Self::ReplaceWhere => "replace_where",
            Self::FullRefresh => "full_refresh",
        }
    }
}

/// What the write covers.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplaceTarget {
    Whole,
    Partitions(Vec<String>),
}

/// Why the planner widened a declaration it could not honour.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", tag = "widened_because")]
pub enum Widening {
    NotIncremental { materialization: String },
    WholeModelInPlan,
    NoPartitionColumn { declared: ReplaceStrategy },
    NoUniqueKey,
}

impl Widening {
    /// One sentence an operator can act on.
    pub fn explain(&self) -> String {
        match self {
            Self::NotIncremental { materialization } => format!(
                "the model is a {materialization}, so it has no partitions to replace in place"
            ),
            Self::WholeModelInPlan => {
                "the plan rebuilds this model in full, so there is nothing to scope to".to_string()
            }
            Self::NoPartitionColumn { declared } => format!(
                "`{}` needs a partition_column and the project declares none",
                declared.as_str()
            ),
            Self::NoUniqueKey => {
                "`merge` needs a unique_key and the project declares none".to_string()
            }
        }
    }
}

/// Why a model is in the plan. Mirrors `freshet_core::BackfillReason`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Its own SQL changed.
    DirectlyChanged,
    /// An upstream model changed in a column this model consumes.
    Downstream {
        because_of: String,
        #[serde(default)]
        via_columns: Vec<String>,
    },
}

/// How much of a model to rebuild. Mirrors `freshet_core::BackfillUnit`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Unit {
    FullModel,
    Partitions(Vec<String>),
}

/// A structured planning failure. When present, `models` is empty.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PlanError {
    pub code: String,
    pub message: String,
}

impl PlanResponse {
    /// The upstream model this one was attributed to, if any.
    pub fn attribution(model: &PlanModel) -> Option<&str> {
        match &model.reason {
            Reason::DirectlyChanged => None,
            Reason::Downstream { because_of, .. } => Some(because_of.as_str()),
        }
    }
}
