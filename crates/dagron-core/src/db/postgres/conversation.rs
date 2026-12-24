//! Conversations on Postgres (`crate::conversation`). The claim is the
//! task claim's shape, `FOR UPDATE SKIP LOCKED` with a lease and a fence, and
//! every write a holder makes is checked against that fence in the statement
//! that locks the row.

use anyhow::Result;
use serde_json::Value;
use uuid::Uuid;

use super::Pool;
use crate::agent::{AgentDispatch, AgentTask};
use crate::conversation::{
    loop_turn, check_agent, check_key, check_name, json_text, Activation, Appended, Completion, Conversation, ConversationRow,
    Ended, Event, EventRow, JournalEntry, JournalRow, NewStep, Recorded, CONVERSATION_COLUMNS,
    EVENT_COLUMNS, JOURNAL_COLUMNS, OPEN, PAYLOAD_MAX_BYTES, STATE_MAX_BYTES, WAITING, WAKE_PREFIX,
};

/// Wake a runner's waiting claim: an event was appended, an activation let
/// go of a conversation that still has work, or one was let in. Sent on
/// commit.
pub(crate) async fn wake<'e, E>(executor: E, conversation_id: &str) -> Result<()>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    super::notify(executor, &format!("{WAKE_PREFIX}{conversation_id}")).await
}

/// Create a conversation for `agent`, or, when `key` names one the agent has
/// already, return that one unchanged. The `bool` is whether it was created
/// now.
pub async fn create_conversation(
    pool: &Pool,
    agent: &str,
    key: Option<&str>,
    state: Option<&Value>,
    created_by: Option<&str>,
) -> Result<(Conversation, bool)> {
    check_agent(agent)?;
    loop_turn::refuse_callers(agent)?;
    if let Some(k) = key {
        check_key("a conversation's key", k)?;
    }
    let state = match state {
        Some(s) => json_text("the state document", s, STATE_MAX_BYTES)?,
        None => "{}".to_string(),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await?;
    let status = admission(&mut tx, agent).await?;
    let made: Option<ConversationRow> = sqlx::query_as(&format!(
        "INSERT INTO conversations (id, agent, conversation_key, state, created_by, created_at, updated_at, status)
         VALUES ($1, $2, $3, $4, $5, $6, $6, $7)
         ON CONFLICT (agent, conversation_key) WHERE conversation_key IS NOT NULL DO NOTHING
         RETURNING {CONVERSATION_COLUMNS}"
    ))
    .bind(Uuid::new_v4().to_string())
    .bind(agent)
    .bind(key)
    .bind(&state)
    .bind(created_by)
    .bind(&now)
    .bind(status)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(row) = made {
        tx.commit().await?;
        return Ok((row.try_into()?, true));
    }
    // Only a key can conflict, so there is one: the agent's own by that key.
    let row: ConversationRow = sqlx::query_as(&format!(
        "SELECT {CONVERSATION_COLUMNS} FROM conversations WHERE agent = $1 AND conversation_key = $2"
    ))
    .bind(agent)
    .bind(key)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok((row.try_into()?, false))
}

/// Append one event to a conversation's inbox. With an idempotency key, an
/// event is appended once: a repeat answers with the first one's `seq`.
pub async fn append_event(
    pool: &Pool,
    conversation_id: &str,
    kind: &str,
    payload: &Value,
    idempotency_key: Option<&str>,
    sender: Option<&str>,
) -> Result<Appended> {
    check_name("an event's kind", kind)?;
    if let Some(k) = idempotency_key {
        check_key("an event's idempotency key", k)?;
    }
    let payload = json_text("an event's payload", payload, PAYLOAD_MAX_BYTES)?;
    refuse_loop(pool, conversation_id).await?;
    let mut tx = pool.begin().await?;
    let appended = append_in(&mut tx, conversation_id, kind, &payload, idempotency_key, sender, None).await?;
    tx.commit().await?;
    Ok(appended)
}

/// [`append_event`] within the caller's transaction, `payload` already
/// checked and stored as text. The row is locked first: appends to one
/// conversation queue there, so the idempotency check sees an append that
/// raced this one, and nothing is written for a repeat.
async fn append_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    conversation_id: &str,
    kind: &str,
    payload: &str,
    idempotency_key: Option<&str>,
    sender: Option<&str>,
    reply_to: Option<&str>,
) -> Result<Appended> {
    let status: Option<String> = sqlx::query_scalar("SELECT status FROM conversations WHERE id = $1 FOR UPDATE")
        .bind(conversation_id)
        .fetch_optional(&mut **tx)
        .await?;
    match status.as_deref() {
        None => return Ok(Appended::Missing),
        // A conversation waiting to be let in takes events all the same.
        Some(OPEN) | Some(WAITING) => {}
        Some(_) => return Ok(Appended::Closed),
    }
    if let Some(k) = idempotency_key {
        let before: Option<i64> = sqlx::query_scalar(
            "SELECT seq FROM conversation_events WHERE conversation_id = $1 AND idempotency_key = $2",
        )
        .bind(conversation_id)
        .bind(k)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(seq) = before {
            return Ok(Appended::Duplicate { seq });
        }
    }
    let now = chrono::Utc::now().to_rfc3339();
    let seq: i64 = sqlx::query_scalar(
        "UPDATE conversations
         SET event_seq = event_seq + 1, ready_at = COALESCE(ready_at, $2), updated_at = $2
         WHERE id = $1
         RETURNING event_seq",
    )
    .bind(conversation_id)
    .bind(&now)
    .fetch_one(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO conversation_events
             (conversation_id, seq, kind, payload, idempotency_key, sender, created_at, reply_to)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(conversation_id)
    .bind(seq)
    .bind(kind)
    .bind(payload)
    .bind(idempotency_key)
    .bind(sender)
    .bind(&now)
    .bind(reply_to)
    .execute(&mut **tx)
    .await?;
    wake(&mut **tx, conversation_id).await?;
    Ok(Appended::New { seq })
}

/// A workflow's message to an agent (`type: agent`), sent and waited on: the
/// agent's conversation of `call.key` (made for it where there is none), the
/// message appended with `reply_to` naming the task, and the task parked on
/// the conversation, under its claim's fence, in one transaction. So an answer
/// can come only once the task waits for it. Appended once per attempt (the
/// key `task:<id>:<attempt>`); a message an earlier dispatch of the attempt
/// sent, and that was answered already, resolves the task at once.
pub async fn dispatch_agent_task(
    pool: &Pool,
    task: &AgentTask<'_>,
    call: &crate::dag::AgentCall,
) -> Result<AgentDispatch> {
    check_agent(&call.name)?;
    if let Some(k) = &call.key {
        check_key("agent.key", k)?;
    }
    let payload = json_text("agent.message", &call.message, PAYLOAD_MAX_BYTES)?;
    let sender = task.sender();
    let now_dt = chrono::Utc::now();
    let now = now_dt.to_rfc3339();
    // Its wait for the answer ends here (the `agent_deadlines` sweep). Held
    // to a year, so that no `timeout_secs` overflows the date.
    let wait = i64::try_from(task.deadline_secs).unwrap_or(i64::MAX).min(365 * 24 * 3600);
    let deadline_at = (now_dt + chrono::TimeDelta::seconds(wait)).to_rfc3339();
    let mut tx = pool.begin().await?;
    let status = admission(&mut tx, &call.name).await?;
    let made: Option<String> = sqlx::query_scalar(
        "INSERT INTO conversations (id, agent, conversation_key, state, created_by, created_at, updated_at, status)
         VALUES ($1, $2, $3, '{}', $4, $5, $5, $6)
         ON CONFLICT (agent, conversation_key) WHERE conversation_key IS NOT NULL DO NOTHING
         RETURNING id",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&call.name)
    .bind(call.key.as_deref())
    .bind(&sender)
    .bind(&now)
    .bind(status)
    .fetch_optional(&mut *tx)
    .await?;
    let conversation_id = match made {
        Some(id) => id,
        None => {
            sqlx::query_scalar("SELECT id FROM conversations WHERE agent = $1 AND conversation_key = $2")
                .bind(&call.name)
                .bind(call.key.as_deref())
                .fetch_one(&mut *tx)
                .await?
        }
    };
    let key = task.idempotency_key();
    let seq = match append_in(&mut tx, &conversation_id, "message", &payload, Some(&key), Some(&sender), Some(task.id))
        .await?
    {
        Appended::New { seq } | Appended::Duplicate { seq } => seq,
        Appended::Closed => return Ok(AgentDispatch::Closed { conversation_id }),
        Appended::Missing => anyhow::bail!("conversation {conversation_id} went missing as it was messaged"),
    };
    let parked = sqlx::query(
        "UPDATE task_runs SET agent_conversation = $1, agent_deadline_at = $4,
                              claimed_by = NULL, lease_expires_at = NULL
         WHERE id = $2 AND status = 'running' AND version = $3 AND stop_requested_at IS NULL",
    )
    .bind(&conversation_id)
    .bind(task.id)
    .bind(task.fence)
    .bind(&deadline_at)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if parked == 0 {
        // Asked to stop, or its claim taken back: nothing is sent.
        tx.rollback().await?;
        return Ok(AgentDispatch::NotParked);
    }
    // Sent by an earlier dispatch of this attempt, and answered already.
    let answered: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT answer, answer_error FROM conversation_events
         WHERE conversation_id = $1 AND seq = $2 AND answered_at IS NOT NULL",
    )
    .bind(&conversation_id)
    .bind(seq)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((answer, error)) = answered {
        let (status, output) = match error {
            Some(e) => ("failed", e),
            None => ("succeeded", answer.unwrap_or_default()),
        };
        resolve_agent_task(&mut tx, task.id, &conversation_id, status, &output, &now).await?;
    }
    tx.commit().await?;
    Ok(AgentDispatch::Parked { conversation_id, seq })
}

/// Resolve the task parked on `conversation_id`'s message, guarded on the
/// parked shape, and advance its dependents, as a resolved sub-workflow
/// trigger's are; its run is woken. `false` where it waits no more (its run
/// stopped, or it was resolved before).
async fn resolve_agent_task(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    task_id: &str,
    conversation_id: &str,
    status: &str,
    output: &str,
    now: &str,
) -> Result<bool> {
    let run: Option<String> = sqlx::query_scalar(
        "UPDATE task_runs
         SET status = $1, output = $2, finished_at = $3, agent_conversation = NULL,
             agent_deadline_at = NULL
         WHERE id = $4 AND status = 'running' AND agent_conversation = $5
         RETURNING run_id",
    )
    .bind(status)
    .bind(output)
    .bind(now)
    .bind(task_id)
    .bind(conversation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(run_id) = run else { return Ok(false) };
    sqlx::query(
        "UPDATE task_runs SET remaining_deps = remaining_deps - 1
         WHERE id IN (SELECT dependent_id FROM task_dependencies WHERE dependency_id = $1)
           AND status = 'pending'",
    )
    .bind(task_id)
    .execute(&mut **tx)
    .await?;
    // Ended outside the engine's own completion, in dagron-api's answer or the
    // engine's dispatch: counted by an engine's `finishes` sweep, once.
    super::queue_finish(&mut **tx, task_id, status == "succeeded").await?;
    super::notify(&mut **tx, &run_id).await?;
    Ok(true)
}

/// Claim up to `limit` conversations of `agents` that have work: an event no
/// activation has seen, or a timer that has passed. A lapsed lease is taken
/// over. Each claim's `version` is its fence.
pub async fn claim_activations(pool: &Pool, holder: &str, agents: &[String], limit: i64) -> Result<Vec<Activation>> {
    // One wall-clock read for the gate and the lease, as the task claim does.
    let now_dt = chrono::Utc::now();
    let lease = (now_dt + chrono::TimeDelta::seconds(crate::db::lease_secs())).to_rfc3339();
    claim(pool, holder, None, agents, limit, &now_dt.to_rfc3339(), &lease).await
}

/// Claim for a runner session: as [`claim_activations`], held by the session
/// (`session_id`) on the session's own lease, which its heartbeat renews
/// ([`renew_session_activations`]).
pub async fn claim_activations_for_session(
    pool: &Pool,
    session_id: &str,
    holder: &str,
    agents: &[String],
    limit: i64,
    session_lease_expires_at: &str,
) -> Result<Vec<Activation>> {
    let now = chrono::Utc::now().to_rfc3339();
    claim(pool, holder, Some(session_id), agents, limit, &now, session_lease_expires_at).await
}

async fn claim(
    pool: &Pool,
    holder: &str,
    session_id: Option<&str>,
    agents: &[String],
    limit: i64,
    now: &str,
    lease: &str,
) -> Result<Vec<Activation>> {
    if agents.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let rows: Vec<ConversationRow> = sqlx::query_as(&format!(
        "UPDATE conversations
         SET claimed_by = $1, lease_expires_at = $2, version = version + 1, session_id = $6, updated_at = $3
         WHERE id IN (
             SELECT id FROM conversations
             WHERE status = 'open'
               AND agent = ANY($4::text[])
               AND (event_seq > seen_seq OR (wake_at IS NOT NULL AND wake_at <= $3))
               AND (claimed_by IS NULL OR lease_expires_at < $3)
             ORDER BY COALESCE(ready_at, wake_at), id
             LIMIT $5
             FOR UPDATE SKIP LOCKED
         )
         RETURNING {CONVERSATION_COLUMNS}"
    ))
    .bind(holder)
    .bind(lease)
    .bind(now)
    .bind(agents)
    .bind(limit)
    .bind(session_id)
    .fetch_all(pool)
    .await?;

    let mut claimed = Vec::with_capacity(rows.len());
    for row in rows {
        let conversation: Conversation = row.try_into()?;
        let (events, journal) = unfinished(pool, &conversation).await?;
        claimed.push(Activation { conversation, events, journal });
    }
    Ok(claimed)
}

/// The events an activation's handler has not finished, and their turns'
/// journal.
async fn unfinished(pool: &Pool, c: &Conversation) -> Result<(Vec<Event>, Vec<JournalEntry>)> {
    let events: Vec<EventRow> = sqlx::query_as(&format!(
        "SELECT {EVENT_COLUMNS} FROM conversation_events
         WHERE conversation_id = $1 AND seq > $2 AND seq <= $3 ORDER BY seq"
    ))
    .bind(&c.id)
    .bind(c.read_seq)
    .bind(c.event_seq)
    .fetch_all(pool)
    .await?;
    let journal: Vec<JournalRow> = sqlx::query_as(&format!(
        "SELECT {JOURNAL_COLUMNS} FROM conversation_journal
         WHERE conversation_id = $1 AND turn > $2 ORDER BY seq"
    ))
    .bind(&c.id)
    .bind(c.read_seq)
    .fetch_all(pool)
    .await?;
    Ok((
        events.into_iter().map(Event::try_from).collect::<Result<_>>()?,
        journal.into_iter().map(JournalEntry::try_from).collect::<Result<_>>()?,
    ))
}

/// Extend the holder's lease. `false` when the claim is no longer its own.
pub async fn renew_activation(pool: &Pool, conversation_id: &str, holder: &str, fence: i64) -> Result<bool> {
    let lease = (chrono::Utc::now() + chrono::TimeDelta::seconds(crate::db::lease_secs())).to_rfc3339();
    let done = sqlx::query(
        "UPDATE conversations SET lease_expires_at = $4
         WHERE id = $1 AND claimed_by = $2 AND version = $3",
    )
    .bind(conversation_id)
    .bind(holder)
    .bind(fence)
    .bind(&lease)
    .execute(pool)
    .await?
    .rows_affected();
    Ok(done == 1)
}

/// Record a step in the journal, under the holder's fence, and extend its
/// lease. The first write of a key wins: a key already finished is returned
/// as it stands, and a `started` one can be finished once.
pub async fn record_step(
    pool: &Pool,
    conversation_id: &str,
    holder: &str,
    fence: i64,
    step: &NewStep,
) -> Result<Recorded> {
    let output = step.checked()?;
    let now_dt = chrono::Utc::now();
    let now = now_dt.to_rfc3339();
    let lease = (now_dt + chrono::TimeDelta::seconds(crate::db::lease_secs())).to_rfc3339();
    let mut tx = pool.begin().await?;

    // The lease only ever grows here: a session holds its conversations on
    // its own, longer lease, which a step must not cut short.
    let held: Option<(i64, i64)> = sqlx::query_as(
        "UPDATE conversations SET lease_expires_at = GREATEST(lease_expires_at, $4)
         WHERE id = $1 AND claimed_by = $2 AND version = $3
         RETURNING read_seq, event_seq",
    )
    .bind(conversation_id)
    .bind(holder)
    .bind(fence)
    .bind(&lease)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((read_seq, event_seq)) = held else {
        return Ok(Recorded::Stale);
    };
    if step.turn <= read_seq || step.turn > event_seq {
        return Err(crate::conversation::Invalid(format!(
            "turn {} is not an unfinished event of this conversation ({}..={event_seq})",
            step.turn,
            read_seq + 1
        ))
        .into());
    }

    let before: Option<JournalRow> = sqlx::query_as(&format!(
        "SELECT {JOURNAL_COLUMNS} FROM conversation_journal WHERE conversation_id = $1 AND step_key = $2"
    ))
    .bind(conversation_id)
    .bind(&step.step_key)
    .fetch_optional(&mut *tx)
    .await?;
    let ended_at = step.status.is_terminal().then_some(now.as_str());
    let recorded = match before {
        Some(row) => {
            let entry = JournalEntry::try_from(row)?;
            if entry.status.is_terminal() || !step.status.is_terminal() {
                Recorded::Existing(entry)
            } else {
                sqlx::query(
                    "UPDATE conversation_journal
                     SET status = $3, output = $4, error = $5, input_hash = COALESCE($6, input_hash),
                         fence = $7, ended_at = $8
                     WHERE conversation_id = $1 AND step_key = $2",
                )
                .bind(conversation_id)
                .bind(&step.step_key)
                .bind(step.status.as_str())
                .bind(&output)
                .bind(&step.error)
                .bind(&step.input_hash)
                .bind(fence)
                .bind(ended_at)
                .execute(&mut *tx)
                .await?;
                Recorded::Written { seq: entry.seq }
            }
        }
        None => {
            // The conversation's row is held, so no other write can take the
            // same position.
            let seq: i64 = sqlx::query_scalar(
                "INSERT INTO conversation_journal
                     (conversation_id, seq, step_key, turn, kind, status, input_hash, output, error,
                      fence, started_at, ended_at)
                 SELECT $1, COALESCE(MAX(seq), 0) + 1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
                 FROM conversation_journal WHERE conversation_id = $1
                 RETURNING seq",
            )
            .bind(conversation_id)
            .bind(&step.step_key)
            .bind(step.turn)
            .bind(&step.kind)
            .bind(step.status.as_str())
            .bind(&step.input_hash)
            .bind(&output)
            .bind(&step.error)
            .bind(fence)
            .bind(&now)
            .bind(ended_at)
            .fetch_one(&mut *tx)
            .await?;
            Recorded::Written { seq }
        }
    };
    tx.commit().await?;
    Ok(recorded)
}

/// End the holder's activation: write how far it got and the state, and let
/// go of the claim. A conversation with an event the activation did not see is
/// claimable again at once.
pub async fn complete_activation(
    pool: &Pool,
    conversation_id: &str,
    holder: &str,
    fence: i64,
    completion: &Completion,
) -> Result<Ended> {
    let (wake_at, state) = completion.checked()?;
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await?;
    let held: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT read_seq, seen_seq, event_seq FROM conversations
         WHERE id = $1 AND claimed_by = $2 AND version = $3
         FOR UPDATE",
    )
    .bind(conversation_id)
    .bind(holder)
    .bind(fence)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((read_seq, seen_seq, event_seq)) = held else {
        return Ok(Ended::Stale);
    };
    completion.against(read_seq, seen_seq, event_seq)?;
    sqlx::query(
        "UPDATE conversations
         SET read_seq = $2, seen_seq = $3, wake_at = $4, state = COALESCE($5, state),
             claimed_by = NULL, lease_expires_at = NULL, session_id = NULL,
             ready_at = CASE WHEN status = 'open' AND event_seq > $3 THEN COALESCE(ready_at, $6) END,
             updated_at = $6
         WHERE id = $1",
    )
    .bind(conversation_id)
    .bind(completion.read_through)
    .bind(completion.seen_through)
    .bind(&wake_at)
    .bind(&state)
    .bind(&now)
    .execute(&mut *tx)
    .await?;
    // The answers of the turns it finished, each written once, and the task
    // waiting on it resolved with it.
    for answer in &completion.answers {
        let (status, output) = answer.outcome()?;
        let waiting: Option<String> = sqlx::query_scalar(
            "UPDATE conversation_events
             SET answer = $3, answer_error = $4, answered_at = $5
             WHERE conversation_id = $1 AND seq = $2 AND reply_to IS NOT NULL AND answered_at IS NULL
             RETURNING reply_to",
        )
        .bind(conversation_id)
        .bind(answer.seq)
        .bind((status == "succeeded").then_some(output.as_str()))
        .bind((status == "failed").then_some(output.as_str()))
        .bind(&now)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(task_id) = waiting {
            resolve_agent_task(&mut tx, &task_id, conversation_id, status, &output, &now).await?;
        }
    }
    if event_seq > completion.seen_through {
        wake(&mut *tx, conversation_id).await?;
    }
    tx.commit().await?;
    Ok(Ended::Done)
}

/// Let go of the holder's activation without consuming anything: its events
/// are handed to the next claim as they were. `false` when the claim is no
/// longer its own.
pub async fn release_activation(pool: &Pool, conversation_id: &str, holder: &str, fence: i64) -> Result<bool> {
    let mut tx = pool.begin().await?;
    let done = sqlx::query(
        "UPDATE conversations SET claimed_by = NULL, lease_expires_at = NULL, session_id = NULL
         WHERE id = $1 AND claimed_by = $2 AND version = $3",
    )
    .bind(conversation_id)
    .bind(holder)
    .bind(fence)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if done == 1 {
        wake(&mut *tx, conversation_id).await?;
    }
    tx.commit().await?;
    Ok(done == 1)
}

/// Whether any conversation of `agents` is claimable now: a waiting claim's
/// cheap look, a read, before it writes.
pub async fn conversations_ready(pool: &Pool, agents: &[String]) -> Result<bool> {
    if agents.is_empty() {
        return Ok(false);
    }
    let now = chrono::Utc::now().to_rfc3339();
    let ready: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM conversations
             WHERE status = 'open'
               AND agent = ANY($1::text[])
               AND (event_seq > seen_seq OR (wake_at IS NOT NULL AND wake_at <= $2))
               AND (claimed_by IS NULL OR lease_expires_at < $2))",
    )
    .bind(agents)
    .bind(&now)
    .fetch_one(pool)
    .await?;
    Ok(ready)
}

/// How many conversations `holder` holds on a live lease: the part of a
/// session's capacity they take.
pub async fn held_activations(pool: &Pool, holder: &str) -> Result<i64> {
    let now = chrono::Utc::now().to_rfc3339();
    let held: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM conversations WHERE claimed_by = $1 AND lease_expires_at >= $2",
    )
    .bind(holder)
    .bind(&now)
    .fetch_one(pool)
    .await?;
    Ok(held)
}

/// A session's heartbeat for its conversations: each one `held` names that is
/// still the session's, under that fence, has its lease put to the session's.
/// Returns those named that are not the session's any more (taken over).
pub async fn renew_session_activations(
    pool: &Pool,
    session_id: &str,
    holder: &str,
    held: &[(String, i64)],
    session_lease_expires_at: &str,
) -> Result<Vec<String>> {
    if held.is_empty() {
        return Ok(Vec::new());
    }
    let (ids, fences): (Vec<String>, Vec<i64>) = held.iter().cloned().unzip();
    let renewed: Vec<String> = sqlx::query_scalar(
        "UPDATE conversations c SET lease_expires_at = $3
         FROM UNNEST($4::text[], $5::bigint[]) AS h(id, fence)
         WHERE c.id = h.id AND c.version = h.fence AND c.claimed_by = $2 AND c.session_id = $1
         RETURNING c.id",
    )
    .bind(session_id)
    .bind(holder)
    .bind(session_lease_expires_at)
    .bind(&ids)
    .bind(&fences)
    .fetch_all(pool)
    .await?;
    Ok(ids.into_iter().filter(|id| !renewed.contains(id)).collect())
}

/// Who holds a conversation's claim, if anyone: the runner routes check that
/// it is the caller's before they write under its fence.
pub async fn activation_holder(pool: &Pool, conversation_id: &str) -> Result<Option<String>> {
    let holder: Option<Option<String>> =
        sqlx::query_scalar("SELECT claimed_by FROM conversations WHERE id = $1")
            .bind(conversation_id)
            .fetch_optional(pool)
            .await?;
    Ok(holder.flatten())
}

/// Close a conversation: it takes no more events and is not claimed again.
/// An activation in flight may still record its steps and complete. `false`
/// when it was not open.
pub async fn close_conversation(pool: &Pool, conversation_id: &str) -> Result<bool> {
    refuse_loop(pool, conversation_id).await?;
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = pool.begin().await?;
    let agent: Option<String> = sqlx::query_scalar(
        "UPDATE conversations SET status = 'closed', ready_at = NULL, wake_at = NULL, updated_at = $2
         WHERE id = $1 AND status IN ($3, $4)
         RETURNING agent",
    )
    .bind(conversation_id)
    .bind(&now)
    .bind(OPEN)
    .bind(WAITING)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(agent) = agent else {
        tx.commit().await?;
        return Ok(false);
    };
    // Its place is the next one's, where its agent caps how many are open.
    for id in admit_waiting(&mut tx, &agent).await? {
        wake(&mut *tx, &id).await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// A caller's write to a loop's conversation refused
/// ([`loop_turn::refuse_callers`]); nothing for any other, or none.
async fn refuse_loop(pool: &Pool, conversation_id: &str) -> Result<()> {
    let agent: Option<String> = sqlx::query_scalar("SELECT agent FROM conversations WHERE id = $1")
        .bind(conversation_id)
        .fetch_optional(pool)
        .await?;
    agent.map_or(Ok(()), |a| loop_turn::refuse_callers(&a))
}

/// Park a `repeat:` loop's trigger on its turn's child run, and record the
/// turn in the loop's conversation, in one transaction
/// ([`crate::conversation::loop_turn`]): the conversation made where the task
/// has none (or opened again, where a rerun finds it closed), the turn's
/// message appended and read at once, and its `workflow` step `started`.
/// `false`, and nothing written, where the trigger could not be parked (as
/// [`super::park_subworkflow`]).
pub async fn park_loop_turn(pool: &Pool, turn: &loop_turn::Turn<'_>) -> Result<bool> {
    let now = chrono::Utc::now().to_rfc3339();
    let sender = format!("run:{}/{}", turn.run_id, turn.task_name);
    let mut tx = pool.begin().await?;
    // The task's row first, then the conversation's: the order a stop takes
    // them in ([`stop_loops`]), so that a stop and a park wait on each other
    // rather than deadlock, and a stop that waited sees the turn parked.
    let parkable: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM task_runs
         WHERE id = $1 AND status = 'running' AND version = $2 AND stop_requested_at IS NULL
         FOR UPDATE",
    )
    .bind(turn.task_id)
    .bind(turn.fence)
    .fetch_optional(&mut *tx)
    .await?;
    if parkable.is_none() {
        tx.rollback().await?;
        return Ok(false);
    }
    // Never past a cap: a loop is held by its `max_iterations` and its
    // workflow's `max_active_runs`, not by a worker's room.
    sqlx::query(
        "INSERT INTO conversations (id, agent, conversation_key, state, created_by, created_at, updated_at, status)
         VALUES ($1, $2, $3, '{}', $4, $5, $5, $6)
         ON CONFLICT (agent, conversation_key) WHERE conversation_key IS NOT NULL DO NOTHING",
    )
    .bind(Uuid::new_v4().to_string())
    .bind(loop_turn::AGENT)
    .bind(loop_turn::key(turn.run_id, turn.task_name))
    .bind(&sender)
    .bind(&now)
    .bind(OPEN)
    .execute(&mut *tx)
    .await?;
    let conversation_id: String = sqlx::query_scalar(
        "UPDATE conversations SET status = $3, updated_at = $4
         WHERE agent = $1 AND conversation_key = $2
         RETURNING id",
    )
    .bind(loop_turn::AGENT)
    .bind(loop_turn::key(turn.run_id, turn.task_name))
    .bind(OPEN)
    .bind(&now)
    .fetch_one(&mut *tx)
    .await?;
    let parked = sqlx::query(
        "UPDATE task_runs SET sub_run_id = $1, loop_conversation = $2,
                              claimed_by = NULL, lease_expires_at = NULL
         WHERE id = $3 AND status = 'running' AND version = $4 AND stop_requested_at IS NULL",
    )
    .bind(turn.child_run_id)
    .bind(&conversation_id)
    .bind(turn.task_id)
    .bind(turn.fence)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if parked == 0 {
        tx.rollback().await?;
        return Ok(false);
    }
    let message = loop_turn::message(turn.iteration, turn.workflow);
    let idempotency = loop_turn::idempotency_key(turn.task_id, turn.logical_attempt);
    let seq = match append_in(&mut tx, &conversation_id, "message", &message, Some(&idempotency), Some(&sender), Some(turn.task_id))
        .await?
    {
        Appended::New { seq } | Appended::Duplicate { seq } => seq,
        Appended::Closed | Appended::Missing => {
            anyhow::bail!("loop conversation {conversation_id} could not take its turn")
        }
    };
    // The engine reads its own message as it sends it: nothing is left for a
    // worker to claim.
    sqlx::query(
        "UPDATE conversations SET read_seq = GREATEST(read_seq, $2), seen_seq = GREATEST(seen_seq, $2) WHERE id = $1",
    )
    .bind(&conversation_id)
    .bind(seq)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO conversation_journal
             (conversation_id, seq, step_key, turn, kind, status, output, fence, started_at)
         SELECT $1, COALESCE(MAX(seq), 0) + 1, $2, $3, $4, 'started', $5, $6, $7
         FROM conversation_journal WHERE conversation_id = $1
         ON CONFLICT (conversation_id, step_key) DO NOTHING",
    )
    .bind(&conversation_id)
    .bind(loop_turn::step_key(seq))
    .bind(seq)
    .bind(loop_turn::STEP)
    .bind(loop_turn::started(turn.child_run_id, turn.iteration))
    .bind(turn.fence)
    .bind(&now)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Finish the loop turn that `task_id` was parked on `child_run_id` for, in
/// the transaction that decided its trigger: its step and its message's
/// answer the child's end and output, and, where the loop is over (`close`),
/// its conversation closed. Nothing for a trigger that is not a loop, or a
/// turn already finished.
pub(crate) async fn end_loop_turn(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    task_id: &str,
    child_run_id: &str,
    close: bool,
) -> Result<()> {
    let Some(conversation_id): Option<String> =
        sqlx::query_scalar("SELECT loop_conversation FROM task_runs WHERE id = $1")
            .bind(task_id)
            .fetch_optional(&mut **tx)
            .await?
            .flatten()
    else {
        return Ok(());
    };
    let child: Option<(String, Option<String>)> =
        sqlx::query_as("SELECT status, output FROM workflow_runs WHERE id = $1")
            .bind(child_run_id)
            .fetch_optional(&mut **tx)
            .await?;
    let (status, output) = child.unwrap_or_else(|| ("failed".to_string(), None));
    let now = chrono::Utc::now().to_rfc3339();
    let open: Option<(i64, i64)> = sqlx::query_as(
        "SELECT turn, COALESCE((output::jsonb ->> 'iteration')::bigint, 0) FROM conversation_journal
         WHERE conversation_id = $1 AND kind = $2 AND status = 'started'
           AND output::jsonb ->> 'run_id' = $3",
    )
    .bind(&conversation_id)
    .bind(loop_turn::STEP)
    .bind(child_run_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((turn, iteration)) = open {
        let (doc, error) = loop_turn::ended(child_run_id, iteration, &status, output.as_deref());
        finish_turn(tx, &conversation_id, turn, &doc, error.as_deref(), output.as_deref(), &now).await?;
    }
    if close {
        close_loop(tx, &conversation_id, &now).await?;
    }
    Ok(())
}

/// A loop turn's step and its message's answer, as its run ended.
async fn finish_turn(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    conversation_id: &str,
    turn: i64,
    doc: &str,
    error: Option<&str>,
    answer: Option<&str>,
    now: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE conversation_journal SET status = $3, output = $4, error = $5, ended_at = $6
         WHERE conversation_id = $1 AND step_key = $2 AND status = 'started'",
    )
    .bind(conversation_id)
    .bind(loop_turn::step_key(turn))
    .bind(if error.is_some() { "failed" } else { "succeeded" })
    .bind(doc)
    .bind(error)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "UPDATE conversation_events SET answer = $3, answer_error = $4, answered_at = $5
         WHERE conversation_id = $1 AND seq = $2 AND answered_at IS NULL",
    )
    .bind(conversation_id)
    .bind(turn)
    .bind(if error.is_some() { None } else { Some(answer.unwrap_or_default()) })
    .bind(error)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Close a loop's conversation, its loop over.
async fn close_loop(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, conversation_id: &str, now: &str) -> Result<()> {
    sqlx::query(
        "UPDATE conversations SET status = 'closed', ready_at = NULL, wake_at = NULL, updated_at = $2
         WHERE id = $1 AND status = $3",
    )
    .bind(conversation_id)
    .bind(now)
    .bind(OPEN)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// As a run is stopped, the loops of the tasks it stopped (`loops`, as its
/// cancel and its ask to stop returned them): a turn still waiting on its
/// run failed `cancelled`, and the loop's conversation closed. In the stop's
/// transaction, after the task rows it took: [`park_loop_turn`] takes the
/// task's row before the conversation's too, so a park that the stop waited
/// on is among them, and one that waited on the stop finds the task stopped.
/// A trigger a claim holds between two turns is among them: asked to stop,
/// it never parks its next turn ([`park_loop_turn`] is guarded on
/// `stop_requested_at`), so nothing else would close its loop.
pub(crate) async fn stop_loops(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    mut loops: Vec<String>,
    now: &str,
) -> Result<()> {
    loops.sort();
    loops.dedup();
    for conversation_id in loops {
        let open: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT turn, COALESCE(output::jsonb ->> 'run_id', ''),
                    COALESCE((output::jsonb ->> 'iteration')::bigint, 0)
             FROM conversation_journal
             WHERE conversation_id = $1 AND kind = $2 AND status = 'started'",
        )
        .bind(&conversation_id)
        .bind(loop_turn::STEP)
        .fetch_all(&mut **tx)
        .await?;
        for (turn, child, iteration) in open {
            let (doc, error) = loop_turn::ended(&child, iteration, "cancelled", None);
            finish_turn(tx, &conversation_id, turn, &doc, error.as_deref(), None, now).await?;
        }
        close_loop(tx, &conversation_id, now).await?;
    }
    Ok(())
}

/// A conversation, as it stands.
#[cfg(feature = "ops")]
pub async fn get_conversation(pool: &Pool, conversation_id: &str) -> Result<Option<Conversation>> {
    let row: Option<ConversationRow> =
        sqlx::query_as(&format!("SELECT {CONVERSATION_COLUMNS} FROM conversations WHERE id = $1"))
            .bind(conversation_id)
            .fetch_optional(pool)
            .await?;
    row.map(Conversation::try_from).transpose()
}

/// A conversation's inbox after `after`, oldest first.
#[cfg(feature = "ops")]
pub async fn list_conversation_events(
    pool: &Pool,
    conversation_id: &str,
    after: i64,
    limit: i64,
) -> Result<Vec<Event>> {
    let rows: Vec<EventRow> = sqlx::query_as(&format!(
        "SELECT {EVENT_COLUMNS} FROM conversation_events
         WHERE conversation_id = $1 AND seq > $2 ORDER BY seq LIMIT $3"
    ))
    .bind(conversation_id)
    .bind(after)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(Event::try_from).collect()
}

/// A conversation's journal after `after`, in order.
#[cfg(feature = "ops")]
pub async fn list_conversation_journal(
    pool: &Pool,
    conversation_id: &str,
    after: i64,
    limit: i64,
) -> Result<Vec<JournalEntry>> {
    let rows: Vec<JournalRow> = sqlx::query_as(&format!(
        "SELECT {JOURNAL_COLUMNS} FROM conversation_journal
         WHERE conversation_id = $1 AND seq > $2 ORDER BY seq LIMIT $3"
    ))
    .bind(conversation_id)
    .bind(after)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.into_iter().map(JournalEntry::try_from).collect()
}

/// The status a new conversation of `agent` is made in: open, unless an
/// enterprise build's cap on its open conversations is reached, where it
/// waits ([`WAITING`]).
async fn admission(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, agent: &str) -> Result<&'static str> {
    #[cfg(feature = "enterprise")]
    return crate::tokens::admission_status(tx, agent).await;
    #[cfg(not(feature = "enterprise"))]
    {
        let _ = (tx, agent);
        Ok(OPEN)
    }
}

/// Let in the waiting conversations of `agent` its cap has room for (an
/// enterprise build's): their ids. None in an open build, which makes none
/// wait.
pub(crate) async fn admit_waiting(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, agent: &str) -> Result<Vec<String>> {
    #[cfg(feature = "enterprise")]
    return crate::tokens::admit_waiting(tx, agent).await;
    #[cfg(not(feature = "enterprise"))]
    {
        let _ = (tx, agent);
        Ok(Vec::new())
    }
}

/// The conformance gates of `crate::conversation`, the same file on both
/// backends.
#[cfg(test)]
#[path = "../conversation_gates.rs"]
mod conversation_tests;

/// The loop-as-conversation gates (A2), the same file on both backends.
#[cfg(all(test, feature = "ops"))]
#[path = "../loop_gates.rs"]
mod loop_tests;
