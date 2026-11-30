//! The agents registry on Postgres (`crate::agent`), and the runs a
//! conversation starts: found by their step, and reported back to it as they
//! end.

use anyhow::Result;

use super::Pool;
#[cfg(feature = "ops")]
use crate::agent::{Agent, AgentRow, AgentSpec, AGENT_COLUMNS};
use crate::agent::{parse_run_source, run_ended_key, RUN_ENDED};
use crate::conversation::Appended;
#[cfg(feature = "ops")]
use crate::conversation::check_agent;
use crate::models::trigger_kind::CONVERSATION;

/// Register `name`, or change what is registered. The `bool` is whether it
/// was registered now. A spec that changes nothing changes nothing, and its
/// version stays. An enterprise build keeps the agent's policy (`budget`,
/// `max_open_conversations`) in the same transaction, and a higher cap lets
/// its waiting conversations in.
#[cfg(feature = "ops")]
pub async fn put_agent(pool: &Pool, name: &str, spec: &AgentSpec, who: Option<&str>) -> Result<(Agent, bool)> {
    check_agent(name)?;
    spec.validate()?;
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await?;
    let written: Option<AgentRow> = sqlx::query_as(&format!(
        "INSERT INTO agents (name, description, version, created_by, created_at, updated_by, updated_at, isolation)
         VALUES ($1, $2, 1, $3, $4, $3, $4, $5)
         ON CONFLICT (name) DO UPDATE
           SET description = excluded.description, isolation = excluded.isolation,
               version = agents.version + 1,
               updated_by = excluded.updated_by, updated_at = excluded.updated_at
           WHERE agents.description IS DISTINCT FROM excluded.description
              OR agents.isolation IS DISTINCT FROM excluded.isolation
         RETURNING {AGENT_COLUMNS}"
    ))
    .bind(name)
    .bind(&spec.description)
    .bind(who)
    .bind(&now)
    .bind(crate::agent::stored_floor(spec))
    .fetch_optional(&mut *tx)
    .await?;
    // Only an insert writes version 1: a change counts up from it.
    let created = written.as_ref().is_some_and(|r| Agent::from(r.clone()).version == 1);
    #[cfg(feature = "enterprise")]
    {
        let (changed, admitted) = crate::tokens::put_agent_policy(&mut tx, name, spec).await?;
        if changed && written.is_none() {
            sqlx::query(
                "UPDATE agents SET version = version + 1, updated_by = $2, updated_at = $3 WHERE name = $1",
            )
            .bind(name)
            .bind(who)
            .bind(&now)
            .execute(&mut *tx)
            .await?;
        }
        for id in &admitted {
            super::wake(&mut *tx, id).await?;
        }
    }
    let row: AgentRow = sqlx::query_as(&format!("SELECT {AGENT_COLUMNS} FROM agents WHERE name = $1"))
        .bind(name)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    #[allow(unused_mut)]
    let mut agents = [Agent::from(row)];
    #[cfg(feature = "enterprise")]
    crate::tokens::with_policies(pool, &mut agents).await?;
    let [agent] = agents;
    Ok((agent, created))
}

/// A registered agent.
#[cfg(feature = "ops")]
pub async fn get_agent(pool: &Pool, name: &str) -> Result<Option<Agent>> {
    let row: Option<AgentRow> = sqlx::query_as(&format!("SELECT {AGENT_COLUMNS} FROM agents WHERE name = $1"))
        .bind(name)
        .fetch_optional(pool)
        .await?;
    let mut agents: Vec<Agent> = row.map(Agent::from).into_iter().collect();
    #[cfg(feature = "enterprise")]
    crate::tokens::with_policies(pool, &mut agents).await?;
    Ok(agents.pop())
}

/// The registered agents, by name.
#[cfg(feature = "ops")]
pub async fn list_agents(pool: &Pool, limit: i64) -> Result<Vec<Agent>> {
    let rows: Vec<AgentRow> =
        sqlx::query_as(&format!("SELECT {AGENT_COLUMNS} FROM agents ORDER BY name LIMIT $1"))
            .bind(limit)
            .fetch_all(pool)
            .await?;
    #[allow(unused_mut)]
    let mut agents: Vec<Agent> = rows.into_iter().map(Agent::from).collect();
    #[cfg(feature = "enterprise")]
    crate::tokens::with_policies(pool, &mut agents).await?;
    Ok(agents)
}

/// Unregister an agent: its conversations start no more runs. They, and the
/// runs they started, are left as they are. `false` when it was not
/// registered.
#[cfg(feature = "ops")]
pub async fn delete_agent(pool: &Pool, name: &str) -> Result<bool> {
    let gone = sqlx::query("DELETE FROM agents WHERE name = $1")
        .bind(name)
        .execute(pool)
        .await?
        .rows_affected();
    Ok(gone == 1)
}

/// Whether `holder` holds the conversation's claim under `fence`: a read,
/// for a write that is not the conversation's own row (a run it starts).
/// The lease is left as it is.
#[cfg(feature = "ops")]
pub async fn holds_activation(pool: &Pool, conversation_id: &str, holder: &str, fence: i64) -> Result<bool> {
    let held: Option<i64> = sqlx::query_scalar(
        "SELECT version FROM conversations WHERE id = $1 AND claimed_by = $2 AND version = $3",
    )
    .bind(conversation_id)
    .bind(holder)
    .bind(fence)
    .fetch_optional(pool)
    .await?;
    Ok(held.is_some())
}

/// Whether any registered agent has an isolation floor: where none does, no
/// run's floor need be looked for.
pub async fn any_agent_floor(pool: &Pool) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM agents WHERE isolation IS NOT NULL)")
        .fetch_one(pool)
        .await?)
}

/// The isolation floor of the agent whose conversation started `run_id`, or
/// the run above it that did (a `type: workflow` child's): what the engine
/// raises each of its tasks to at dispatch. `None` for a run no
/// conversation started, or whose agent has no floor; `Some(Err(why))` where
/// the stored floor does not parse, which refuses the task rather than run it
/// without one.
pub async fn agent_floor_of_run(pool: &Pool, run_id: &str) -> Result<Option<crate::agent::StoredFloor>> {
    let mut run = run_id.to_string();
    for _ in 0..crate::agent::FLOOR_ANCESTORS {
        let source: Option<Option<String>> =
            sqlx::query_scalar("SELECT source FROM run_triggers WHERE run_id = $1 AND kind = $2")
                .bind(&run)
                .bind(CONVERSATION)
                .fetch_optional(pool)
                .await?;
        if let Some((conversation_id, _)) = source.flatten().as_deref().and_then(parse_run_source) {
            let floor: Option<(String, Option<String>)> = sqlx::query_as(
                "SELECT a.name, a.isolation FROM conversations c JOIN agents a ON a.name = c.agent WHERE c.id = $1",
            )
            .bind(conversation_id)
            .fetch_optional(pool)
            .await?;
            return Ok(floor.and_then(|(agent, stored)| stored.map(|f| crate::agent::read_floor(&agent, &f))));
        }
        let parent: Option<String> =
            sqlx::query_scalar("SELECT run_id FROM task_runs WHERE sub_run_id = $1 LIMIT 1")
                .bind(&run)
                .fetch_optional(pool)
                .await?;
        match parent {
            Some(p) if p != run => run = p,
            _ => return Ok(None),
        }
    }
    Ok(None)
}

/// The run a conversation's step started, if it started one.
#[cfg(feature = "ops")]
pub async fn conversation_step_run(pool: &Pool, conversation_id: &str, step_key: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar("SELECT run_id FROM run_triggers WHERE kind = $1 AND source = $2")
        .bind(CONVERSATION)
        .bind(crate::agent::run_source(conversation_id, step_key))
        .fetch_optional(pool)
        .await?)
}

/// Put a run's end in the inbox of the conversation that started it, once
/// (`run.ended`, under the key `run:<run_id>`): `{run_id, status, output,
/// workflow, step_key}`, `output` the run's result, or for a run that did
/// not succeed, its first failed task's `name: output`. `None` for a run no
/// conversation started; else what the append did, a closed or missing
/// conversation included.
pub async fn report_run_to_conversation(pool: &Pool, run_id: &str, status: &str) -> Result<Option<Appended>> {
    // A run that did not succeed has no result (`result_from` is read on
    // success): its first failed task's name and output say why, for the
    // handler, and the model, to read.
    let row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT t.source,
                COALESCE(NULLIF(wr.output, ''),
                         (SELECT tr.name || ': ' || COALESCE(tr.output, '') FROM task_runs tr
                          WHERE tr.run_id = wr.id AND tr.status = 'failed'
                          ORDER BY tr.finished_at, tr.name LIMIT 1)),
                wd.name
         FROM run_triggers t
         JOIN workflow_runs wr ON wr.id = t.run_id
         LEFT JOIN workflow_definitions wd ON wd.id = wr.definition_id
         WHERE t.run_id = $1 AND t.kind = $2",
    )
    .bind(run_id)
    .bind(CONVERSATION)
    .fetch_optional(pool)
    .await?;
    let Some((Some(source), output, workflow)) = row else {
        return Ok(None);
    };
    let Some((conversation_id, step_key)) = parse_run_source(&source) else {
        return Ok(None);
    };
    let payload = crate::agent::run_ended_payload(run_id, status, output.as_deref(), workflow.as_deref(), step_key);
    let appended = super::append_event(
        pool,
        conversation_id,
        RUN_ENDED,
        &payload,
        Some(&run_ended_key(run_id)),
        Some(crate::models::RunTrigger::ENGINE),
    )
    .await?;
    Ok(Some(appended))
}

/// The conformance gates of `crate::agent`, the same file on both backends.
#[cfg(all(test, feature = "ops"))]
#[path = "../agent_gates.rs"]
mod agent_tests;
