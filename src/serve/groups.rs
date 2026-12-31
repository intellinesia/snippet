//! Group threads over HTTP, and the loop that hands each scheduled group
//! wake to its agent's session.
//!
//! The durable half — membership, posts, reply claims and the wake schedule —
//! lives in [`crate::coordination::groups`]. This module is the app's surface
//! for it plus the delivery half, which reuses the direct-message wake path so
//! a restart loses nothing.

use super::api_error;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post, put};
use serde::Deserialize;

use super::Shared;

/// How many pending group deliveries one pass of the loop takes.
const GROUP_DELIVER_BATCH: u32 = 50;

pub fn router() -> Router<Shared> {
    Router::new()
        .route("/groups", get(list_groups).post(create_group))
        .route("/groups/{id}", put(update_group).delete(delete_group))
        .route("/groups/{id}/events", get(group_events))
        .route("/groups/{id}/post", post(post_group))
}

#[derive(Deserialize)]
struct GroupCreateReq {
    title: String,
    #[serde(default)]
    members: Vec<String>,
    #[serde(default)]
    lead: Option<String>,
}

#[derive(Deserialize)]
struct GroupUpdateReq {
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    lead: Option<String>,
    #[serde(default)]
    add_members: Option<Vec<String>>,
    #[serde(default)]
    remove_members: Option<Vec<String>>,
    /// Scopes by agent id; null or blank clears one.
    #[serde(default)]
    roles: Option<std::collections::BTreeMap<String, Option<String>>>,
}

#[derive(Deserialize)]
struct GroupEventsQuery {
    #[serde(default)]
    after: Option<u64>,
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Deserialize)]
struct GroupPostReq {
    #[serde(default)]
    body: String,
    #[serde(default)]
    mentions: Vec<String>,
    #[serde(default)]
    in_reply_to: Option<String>,
    #[serde(default)]
    reaction: Option<String>,
    #[serde(default)]
    remove: bool,
    #[serde(default)]
    idempotency_key: Option<String>,
    #[serde(default)]
    attachments: Vec<crate::attachments::AttachmentInput>,
    #[serde(default)]
    meta: Vec<crate::items::Input>,
}

fn store_error(status: StatusCode, error: crate::store::StoreError) -> Response {
    match error {
        crate::store::StoreError::InvalidInput(message) => {
            api_error(StatusCode::BAD_REQUEST, message)
        }
        crate::store::StoreError::Refused(refusal) => {
            api_error(StatusCode::BAD_REQUEST, refusal.message)
        }
        other => api_error(status, format!("group: {other}")),
    }
}

/// `id` names a real agent, or Lead's fixed session id.
fn known_agent(d: &Shared, id: &str) -> bool {
    id == crate::lead::SESSION_ID || d.store.get_agent(id).ok().flatten().is_some()
}

#[derive(Deserialize)]
struct GroupListQuery {
    #[serde(default)]
    include_archived: bool,
}

/// GET /groups?include_archived= — the groups the human belongs to, with
/// unread counts. Archived groups (the human left) are listed only with
/// `include_archived=true`, each carrying `status` `archived`.
async fn list_groups(State(d): State<Shared>, Query(q): Query<GroupListQuery>) -> Response {
    match d.store.list_groups(q.include_archived) {
        Ok(groups) => Json(groups).into_response(),
        Err(error) => store_error(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

/// POST /groups {title, members, lead?} — create a group; the human joins
/// automatically. Answers the new group object.
async fn create_group(State(d): State<Shared>, Json(req): Json<GroupCreateReq>) -> Response {
    let title = req.title.trim();
    if title.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "title is required");
    }
    if req.members.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "members must name at least one agent",
        );
    }
    let mut members: Vec<String> = Vec::new();
    for member in &req.members {
        let member = member.trim();
        if member.is_empty() {
            continue;
        }
        if !known_agent(&d, member) {
            return api_error(StatusCode::BAD_REQUEST, format!("unknown agent `{member}`"));
        }
        if !members.iter().any(|m| m == member) {
            members.push(member.to_string());
        }
    }
    if members.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "members must name at least one agent",
        );
    }
    let lead = req.lead.as_deref().map(str::trim).filter(|l| !l.is_empty());
    if let Some(lead) = lead
        && !members.iter().any(|m| m == lead)
    {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("lead `{lead}` is not one of the group's members"),
        );
    }
    let now = chrono::Utc::now().to_rfc3339();
    match d
        .store
        .create_group(title, ("human", "human"), &members, lead, &now)
    {
        Ok(group) => {
            crate::session::emit_device_event(serde_json::json!({
                "kind": "group_changed",
                "group": group,
            }));
            notify_added(&d, &group, members);
            Json(group).into_response()
        }
        Err(error) => store_error(StatusCode::CONFLICT, error),
    }
}

/// DELETE /groups/:id — delete the group, its posts and any pending wakes.
async fn delete_group(
    State(d): State<Shared>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    match d.store.delete_group(&id) {
        Ok(true) => {
            crate::session::emit_device_event(serde_json::json!({
                "kind": "group_deleted",
                "id": id,
            }));
            Json(serde_json::json!({"ok": true})).into_response()
        }
        Ok(false) => api_error(StatusCode::NOT_FOUND, "no such group"),
        Err(error) => store_error(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

fn group_added_envelope(group: &crate::coordination::GroupSummary) -> String {
    let members: Vec<&str> = group
        .members
        .iter()
        .filter(|m| m.kind == "agent")
        .map(|m| m.id.as_str())
        .collect();
    crate::envelope::Envelope::new("group_added")
        .attr("thread_id", &group.id)
        .attr("title", &group.title)
        .attr("members", members.join(", "))
        .attr("lead", group.lead.as_deref().unwrap_or("none"))
        .child(
            "note",
            "you were added to this group chat. Nothing is asked of you now and no post is expected. Posts reach you as <group_message>; message.group (op: post) answers.",
        )
        .render()
}

/// Tell each newly added agent's desk it joined the group, in the background.
fn notify_added(d: &Shared, group: &crate::coordination::GroupSummary, agents: Vec<String>) {
    if agents.is_empty() {
        return;
    }
    let d = d.clone();
    let envelope = group_added_envelope(group);
    tokio::spawn(async move {
        for agent_id in agents {
            if agent_id != crate::lead::SESSION_ID
                && let Err(error) = super::direct::ensure_agent_inbox(&d, &agent_id).await
            {
                eprintln!("[coordination] group notice for {agent_id} not delivered: {error}");
                continue;
            }
            let session_id = super::direct::recipient_session_id(&agent_id);
            if let Err(error) = super::direct::deliver_by_urgency(
                &d,
                &session_id,
                envelope.clone(),
                &serde_json::json!({}),
                false,
            )
            .await
            {
                eprintln!("[coordination] group notice for {agent_id} not delivered: {error}");
            }
        }
    });
}

/// PUT /groups/:id — rename, re-lead, add or remove members. Removing
/// `human` is leaving: the group is archived. Adding `human` rejoins it.
/// Answers the updated group object.
async fn update_group(
    State(d): State<Shared>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(req): Json<GroupUpdateReq>,
) -> Response {
    let Some(group) = d.store.get_group(&id).ok().flatten() else {
        return api_error(StatusCode::NOT_FOUND, "no such group");
    };
    let is_human = |m: &String| m.trim() == "human";
    let rejoin = req.add_members.iter().flatten().any(is_human);
    let leave = req.remove_members.iter().flatten().any(is_human);
    if rejoin && leave {
        return api_error(StatusCode::BAD_REQUEST, "cannot both leave and rejoin");
    }
    let other_edits = req.title.is_some()
        || req.lead.is_some()
        || req.roles.is_some()
        || req.add_members.iter().flatten().any(|m| !is_human(m))
        || req.remove_members.iter().flatten().any(|m| !is_human(m));
    if group.archived_at.is_some() && !rejoin && other_edits {
        return api_error(
            StatusCode::CONFLICT,
            "this group is archived; rejoin it (add_members: [\"human\"]) before editing",
        );
    }
    if rejoin && let Err(error) = d.store.rejoin_group(&id) {
        return store_error(StatusCode::INTERNAL_SERVER_ERROR, error);
    }
    for member in req.add_members.iter().flatten().filter(|m| !is_human(m)) {
        let member = member.trim();
        if !member.is_empty() && !known_agent(&d, member) {
            return api_error(StatusCode::BAD_REQUEST, format!("unknown agent `{member}`"));
        }
    }
    let mut added = Vec::new();
    for member in req.add_members.iter().flatten().filter(|m| !is_human(m)) {
        let member = member.trim();
        if member.is_empty()
            || d.store
                .is_group_member(&id, "agent", member)
                .unwrap_or(false)
        {
            continue;
        }
        if let Err(error) = d.store.add_group_member(&id, member) {
            return store_error(StatusCode::CONFLICT, error);
        }
        added.push(member.to_string());
    }
    for member in req.remove_members.iter().flatten().filter(|m| !is_human(m)) {
        let member = member.trim();
        if member.is_empty() {
            continue;
        }
        if let Err(error) = d.store.remove_group_member(&id, member) {
            return store_error(StatusCode::CONFLICT, error);
        }
    }
    if let Some(lead) = req.lead.as_deref().map(str::trim).filter(|l| !l.is_empty())
        && let Err(error) = d.store.set_group_lead(&id, lead)
    {
        return store_error(StatusCode::BAD_REQUEST, error);
    }
    let now = chrono::Utc::now().to_rfc3339();
    for (agent, scope) in req.roles.iter().flatten() {
        if let Err(error) =
            d.store
                .set_group_role(&id, agent.trim(), scope.as_deref(), "human", &now)
        {
            return store_error(StatusCode::BAD_REQUEST, error);
        }
    }
    if let Some(title) = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        && let Err(error) = d.store.set_group_title(&id, title)
    {
        return store_error(StatusCode::CONFLICT, error);
    }
    if leave && let Err(error) = d.store.leave_group(&id, &chrono::Utc::now().to_rfc3339()) {
        return store_error(StatusCode::INTERNAL_SERVER_ERROR, error);
    }
    match d.store.get_group(&id) {
        Ok(Some(group)) => {
            crate::session::emit_device_event(serde_json::json!({
                "kind": "group_changed",
                "group": group,
            }));
            notify_added(&d, &group, added);
            Json(group).into_response()
        }
        Ok(None) => api_error(StatusCode::NOT_FOUND, "no such group"),
        Err(error) => store_error(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

/// GET /groups/:id/events?after=<sequence>&limit= — one page of the group's
/// posts, oldest first, each woken-for post with its `receipts`. Reading the
/// page marks it read for the human.
async fn group_events(
    State(d): State<Shared>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Query(q): Query<GroupEventsQuery>,
) -> Response {
    if d.store.get_group(&id).ok().flatten().is_none() {
        return api_error(StatusCode::NOT_FOUND, "no such group");
    }
    let after = q.after.unwrap_or(0);
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    match d.store.events_for_thread(&id, after, limit) {
        Ok(mut events) => {
            d.store.attach_desk_decisions(&mut events);
            let up_to = events.last().map(|e| e.sequence).unwrap_or(after);
            let now = chrono::Utc::now().to_rfc3339();
            let _ = d.store.mark_group_read(&id, up_to, &now);
            let ids: Vec<String> = events.iter().map(|e| e.event_id.clone()).collect();
            let mut receipts = match d.store.group_receipts(&ids) {
                Ok(receipts) => receipts,
                Err(error) => {
                    return api_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("group receipts: {error}"),
                    );
                }
            };
            let events: Vec<serde_json::Value> = events
                .into_iter()
                .map(|event| {
                    let found = receipts.remove(&event.event_id);
                    let mut value = serde_json::to_value(event).unwrap_or_default();
                    if let (Some(map), Some(found)) = (value.as_object_mut(), found) {
                        map.insert("receipts".into(), serde_json::json!(found));
                    }
                    value
                })
                .collect();
            Json(events).into_response()
        }
        Err(error) => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("group events: {error}"),
        ),
    }
}

/// POST /groups/:id/post {body, mentions?, in_reply_to?, reaction?} — the human
/// posts to the group; turn-taking is scheduled by the store. With `reaction`
/// the body is empty and `in_reply_to` names the post reacted to. Answers the
/// created event, or the original event when retrying the same idempotency key.
async fn post_group(
    State(d): State<Shared>,
    axum::extract::Path(id): axum::extract::Path<String>,
    Json(mut req): Json<GroupPostReq>,
) -> Response {
    if let Err(refused) = super::check_items(
        &req.body,
        &mut req.meta,
        &req.attachments,
        req.reaction.is_some(),
    ) {
        return refused;
    }
    let (key, fingerprint) = if let Some(key) = req.idempotency_key.as_deref() {
        if key.is_empty()
            || key.len() > 128
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
        {
            return api_error(StatusCode::BAD_REQUEST, "invalid idempotency_key");
        }
        // Compare the original request, not the derived body (attachments
        // might disappear or be transcribed differently between attempts).
        use sha2::{Digest, Sha256};
        let mut signature = serde_json::json!([
            req.body,
            req.mentions,
            req.in_reply_to,
            req.reaction,
            req.remove,
            req.attachments.iter()
                .map(|file| (&file.path, &file.name, file.voice_note))
                .collect::<Vec<_>>(),
        ]);
        // Only a send with items adds a part, so fingerprints already stored still match.
        if !req.meta.is_empty()
            && let Some(parts) = signature.as_array_mut()
        {
            parts.push(serde_json::json!(req.meta));
        }
        let fingerprint = format!("{:x}", Sha256::digest(signature.to_string()));
        // Keep HTTP request keys distinct from internal group event keys.
        let key = format!("group-post:{key}");
        match d.store.human_group_post_for_key(&id, &key) {
            Ok(Some(saved)) => return group_post_response(saved, Some(&fingerprint)),
            Ok(None) => (key, Some(fingerprint)),
            Err(error) => return store_error(StatusCode::INTERNAL_SERVER_ERROR, error),
        }
    } else {
        (uuid::Uuid::new_v4().to_string(), None)
    };
    let mut extra = serde_json::Map::new();
    if let Some(hash) = &fingerprint {
        extra.insert("request_fingerprint".into(), serde_json::json!(hash));
    }
    let has_items = !req.meta.is_empty();
    let mut audience = Vec::new();
    if has_items {
        let Ok(Some(group)) = d.store.get_group(&id) else {
            return api_error(StatusCode::NOT_FOUND, "group unavailable");
        };
        audience.extend(group.members.into_iter().map(|m| (m.kind, m.id)));
    }
    let meta = std::mem::take(&mut req.meta);
    let (body, meta) =
        match super::prepare_body(&d, audience, &req.body, &req.attachments, meta).await {
            Ok(prepared) => prepared,
            Err(refused) => return refused,
        };
    if let Some(meta) = meta {
        extra.insert("meta".into(), meta);
    }
    let body = body.as_str();
    let now = chrono::Utc::now().to_rfc3339();
    let in_reply_to = req
        .in_reply_to
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let reaction = req
        .reaction
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty());
    let posted = if let Some(reaction) = reaction {
        let Some(target) = in_reply_to else {
            return api_error(StatusCode::BAD_REQUEST, "a reaction needs in_reply_to");
        };
        d.store.post_group_reaction_with_outcome(
            &id,
            ("human", "human"),
            target,
            reaction,
            req.remove,
            &key,
            &now,
            fingerprint.as_deref(),
        )
    } else {
        if body.is_empty() && !has_items {
            return api_error(StatusCode::BAD_REQUEST, "body is required");
        }
        let mentions: Vec<String> = req
            .mentions
            .iter()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty())
            .collect();
        let body = match super::transcribe::prepare_message(&d, body.to_string()).await {
            Ok(text) => text,
            Err(error) => return api_error(StatusCode::BAD_REQUEST, error),
        };
        d.store.post_group_message_with_outcome(
            &id,
            ("human", "human"),
            &body,
            &mentions,
            in_reply_to,
            &key,
            &now,
            Some(serde_json::Value::Object(extra)),
        )
    };
    match posted {
        Ok((saved, created)) => {
            if created {
                let _ = d.coordination_events.send(saved.clone());
                crate::session::emit_device_event(serde_json::json!({
                    "kind": "coordination_event",
                    "event": saved.clone(),
                }));
            }
            group_post_response(saved, fingerprint.as_deref())
        }
        Err(error) => store_error(StatusCode::CONFLICT, error),
    }
}

fn group_post_response(
    saved: crate::coordination::types::CoordinationEvent,
    fingerprint: Option<&str>,
) -> Response {
    if let Some(fingerprint) = fingerprint
        && saved.payload["request_fingerprint"]
            .as_str()
            .is_some_and(|original| original != fingerprint)
    {
        return super::idempotency_conflict();
    }
    Json(saved).into_response()
}

/// The `<group_message>` envelope handed to a woken agent. `history` is the
/// prior slice of the thread, rendered by the same digest the DM envelope uses.
/// `members` pairs each agent in the group with the one-line summary of what
/// it is for, so a woken agent can tell who is better placed for what.
/// Why a member is getting a group post.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupWakeKind {
    /// Named, or the lead of an unnamed human post: an answer is owed.
    Asked,
    /// Another member got it first; join only if you add something.
    Optional,
    /// Another agent's post, steered into a running turn.
    Peer,
}

fn group_message_envelope(
    event: &crate::coordination::types::CoordinationEvent,
    title: &str,
    wake: GroupWakeKind,
    history: &[crate::coordination::types::CoordinationEvent],
    members: &[(String, String)],
    replies: &[crate::coordination::types::CoordinationEvent],
    lead: Option<(&str, bool)>,
) -> String {
    let reply_expected = wake == GroupWakeKind::Asked;
    let body = event
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    let mentions: Vec<&str> = event
        .payload
        .get("mentions")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str())
        .collect();
    let member_line: Vec<String> = members
        .iter()
        .map(|(id, summary)| {
            let summary: String = summary.chars().take(120).collect();
            if summary.is_empty() {
                id.clone()
            } else {
                format!("{id}: {summary}")
            }
        })
        .collect();
    let mut envelope = crate::envelope::Envelope::new("group_message")
        .attr("event_id", &event.event_id)
        .attr("thread_id", &event.thread_id)
        .attr("title", title)
        .attr("from", format!("{}:{}", event.actor_kind, event.actor_id))
        .attr("mentions", mentions.join(", "))
        .attr_opt(
            "in_reply_to",
            event.payload.get("in_reply_to").and_then(|v| v.as_str()),
        )
        .attr(
            "reply_expected",
            if reply_expected { "true" } else { "false" },
        )
        .child("members", member_line.join("; "));
    envelope = match lead {
        Some((_, true)) => envelope.child_with(
            "lead",
            &[("agent", "you")],
            "You lead this round. See through anything you commit to. You don't need to describe who owns the work.",
        ),
        Some((lead, false)) => envelope.child_with(
            "lead",
            &[("agent", lead)],
            "owns this round's follow-ups and the summary to the user",
        ),
        None => envelope,
    };
    let note = if wake == GroupWakeKind::Peer {
        "another member just posted this. You are not asked to answer. Plain text is visible only in this session; message.group (op: post) reaches the group."
    } else if !replies.is_empty() {
        "this post has already been answered (replies below). message.group (op: post) reaches the group; plain text is visible only in this session."
    } else if reply_expected {
        "This post is waiting on the group. Use message.group (op: post) with in_reply_to set to this event. reply_stage=status or clarification leaves it owed; answer delivers the result. Plain text stays in this session."
    } else {
        "a member posted this to the group. message.group (op: post) reaches the group; plain text is visible only in this session. Other members may be answering the same post."
    };
    envelope = envelope.child(
        "note",
        format!("{note} Recent history only; use read.thread for more."),
    );
    if reply_expected && replies.is_empty() && group_human_body(event).is_some() {
        envelope = envelope.child("reply_style", crate::prompts::CHAT_REPLY);
    }
    envelope = super::direct::with_history(envelope, history)
        .child_opt("items", crate::items::summary(event))
        .child("body", crate::attachments::model_audio(body));
    let mut answered = String::new();
    for reply in replies {
        let text = reply
            .payload
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let text: String = text.chars().take(400).collect();
        answered.push_str(&format!(
            "- {}: {}\n",
            reply.actor_id,
            text.replace('\n', " ")
        ));
    }
    envelope.child("replies_so_far", answered).render()
}

/// The nudge the lead gets when a human's post has had no reply from anyone
/// in the group for [`crate::coordination::GROUP_UNANSWERED_SECONDS`].
fn group_unanswered_envelope(
    event: &crate::coordination::types::CoordinationEvent,
    waiting_minutes: i64,
) -> String {
    let body = event
        .payload
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    crate::envelope::Envelope::new("owed_reply")
        .attr("from", format!("{}:{}", event.actor_kind, event.actor_id))
        .attr("thread_id", &event.thread_id)
        .attr("event_id", &event.event_id)
        .attr("waiting_minutes", waiting_minutes.to_string())
        .child(
            "note",
            "Nobody has answered this group post yet. Use message.group (op: post) with in_reply_to set to this exact event ID. Use reply_stage=answer for the final result, or reply_stage=status or reply_stage=clarification while it is still owed.",
        )
        .child("body", crate::attachments::model_audio(body))
        .render()
}

/// What a deferred wake did: handed over, found moot, or pushed back because
/// the first responder is still mid-turn and may claim it.
enum GroupWake {
    Delivered,
    Skipped,
    Postponed,
}

/// How long after a post the deferred members keep waiting for the first
/// responder to finish; past this the wake goes out regardless.
const GROUP_CLAIM_WAIT_MAX_SECS: i64 = 60;
const GROUP_CLAIM_RECHECK_SECS: i64 = 10;

/// Whether any agent woken first for this post is still running its turn.
async fn first_responder_busy(d: &Shared, event_id: &str) -> bool {
    let first = d
        .store
        .group_immediate_recipients(event_id)
        .unwrap_or_default();
    for agent_id in first {
        let session_id = super::direct::recipient_session_id(&agent_id);
        let busy = d
            .store
            .get_session_row(&session_id)
            .ok()
            .flatten()
            // A responder waiting on the human (an approval) must not hold the others.
            .is_some_and(|row| row.status == "running");
        if busy {
            return true;
        }
    }
    false
}

/// A member as group envelopes name it: `mobile-design (Sashy)`.
fn member_label(id: &str, nickname: Option<&str>) -> String {
    match nickname.map(str::trim).filter(|n| !n.is_empty()) {
        Some(nick) => format!("{id} ({nick})"),
        None => id.to_string(),
    }
}

fn group_human_body(event: &crate::coordination::types::CoordinationEvent) -> Option<&str> {
    if event.actor_kind != "human"
        || event.actor_id != "human"
        || event.event_type != "group_message"
        || !event.thread_id.starts_with("group:")
        || crate::coordination::unsend::is_unsent(&event.payload)
        || event
            .payload
            .get("reaction")
            .is_some_and(|reaction| !reaction.is_null())
        || event
            .payload
            .get("system")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    {
        return None;
    }
    let body = event.payload.get("body")?.as_str()?.trim();
    if body.is_empty() {
        return None;
    }
    Some(body)
}

fn group_human_direction(event: &crate::coordination::types::CoordinationEvent) -> Option<String> {
    let body = group_human_body(event)?;
    Some(format!(
        "In {} (message {}):\n{body}",
        event.thread_id, event.event_id
    ))
}

pub(super) fn desk_group_turn(
    store: &crate::coordination::Store,
    events: &[crate::coordination::desk_inbox::DeskEvent],
) -> (Option<String>, Option<crate::envelope::Envelope>) {
    // Only one side reference travels with a mixed batch; all of the original
    // messages stay on the board and the batch's actual delivery is unchanged.
    let origin = events
        .iter()
        .filter(|e| e.kind == "group" && e.wake && e.resolved_at.is_none())
        .filter_map(|e| {
            store
                .group_desk_human_origin(&e.id, &e.agent_id, e.thread_id.as_deref()?)
                .ok()
                .flatten()
        })
        .filter(|event| group_human_body(event).is_some())
        .max_by(|a, b| (&a.created_at, a.sequence).cmp(&(&b.created_at, b.sequence)));
    let Some(origin) = origin else {
        return (None, None);
    };
    let direction = group_human_direction(&origin);
    // Don't carry extra conversation excerpts into cross-destination batches.
    // The human's own direction is still selected exactly as before.
    let single_room = events.iter().all(|e| {
        e.thread_id.as_deref() == Some(origin.thread_id.as_str())
            && e.reply_thread
                .as_deref()
                .is_none_or(|thread| thread == origin.thread_id)
    });
    let context = single_room
        .then(|| prior_group_post(store, &origin))
        .flatten();
    (direction, context)
}

// This excerpt is public conversation context, never part of human direction.
// Prefer the actual quote to nearby text; don't substitute another message for
// a deleted quote. Without a quote, only show the immediately preceding agent.
fn prior_group_post(
    store: &crate::coordination::Store,
    origin: &crate::coordination::types::CoordinationEvent,
) -> Option<crate::envelope::Envelope> {
    let quote = origin.payload.get("in_reply_to").and_then(|v| v.as_str());
    let prior = if let Some(id) = quote {
        store.event_by_id(id).ok()??
    } else {
        store
            .events_before(&origin.thread_id, origin.sequence, 1)
            .ok()?
            .pop()?
    };
    if prior.thread_id != origin.thread_id
        || prior.sequence >= origin.sequence
        || prior.event_type != "group_message"
        || !(prior.actor_kind == "agent" || (quote.is_some() && prior.actor_kind == "human"))
        || crate::coordination::unsend::is_unsent(&prior.payload)
        || ["auto", "reaction"]
            .iter()
            .any(|k| prior.payload.get(k).is_some_and(|v| !v.is_null()))
        || prior.payload.get("system").and_then(|v| v.as_bool()) == Some(true)
    {
        return None;
    }
    let body = crate::items::visible_words(prior.payload.get("body")?.as_str()?.trim());
    if body.is_empty() {
        return None;
    }
    let mut chars = body.chars();
    let mut excerpt: String = chars.by_ref().take(240).collect();
    if chars.next().is_some() {
        excerpt.push('…');
    }
    Some(
        crate::envelope::Envelope::new("group_context")
            .attr("thread_id", &origin.thread_id)
            .attr("for_message", &origin.event_id)
            .attr("event_id", &prior.event_id)
            .attr(
                "relation",
                if quote.is_some() {
                    "quoted"
                } else {
                    "previous"
                },
            )
            .attr("from", format!("{}:{}", prior.actor_kind, prior.actor_id))
            .child("excerpt", excerpt),
    )
}

/// Hand one scheduled group wake to its agent's session. A deferred wake
/// whose post already has a reply is skipped — that is the claim window.
async fn deliver_group(
    d: &Shared,
    pending: &crate::coordination::PendingDirectMessage,
) -> Result<GroupWake, String> {
    let event = &pending.event;
    let agent_id = pending.recipient_id.as_str();
    let now = chrono::Utc::now().to_rfc3339();
    if d.store
        .get_group(&event.thread_id)
        .ok()
        .flatten()
        .is_none_or(|group| group.archived_at.is_some())
    {
        return Ok(GroupWake::Skipped);
    }
    if pending.recipient_kind == "group_unanswered" {
        if d.store.group_post_engaged(event).unwrap_or(false) {
            return Ok(GroupWake::Skipped);
        }
        let waiting = chrono::DateTime::parse_from_rfc3339(&event.created_at)
            .map(|at| (chrono::Utc::now() - at.with_timezone(&chrono::Utc)).num_minutes())
            .unwrap_or_default();
        if agent_id != crate::lead::SESSION_ID {
            let body = event
                .payload
                .get("body")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let desk_event = crate::coordination::desk_inbox::NewDeskEvent {
                agent_id: agent_id.to_string(),
                kind: "group".to_string(),
                thread_id: Some(event.thread_id.clone()),
                reply_thread: Some(event.thread_id.clone()),
                source_ref: Some(format!("unanswered:{}", event.event_id)),
                priority: 30,
                is_mention: true,
                summary: format!(
                    "Unanswered in group for {waiting}m [msg:{}]: {body}",
                    event.event_id
                ),
                payload: Some(serde_json::json!({
                    "event_id": event.event_id,
                    "group_id": event.thread_id,
                    "unanswered_minutes": waiting,
                })),
                deadline_at: None,
                wake: true,
            };
            d.store
                .enqueue_desk_event(&desk_event, &now)
                .map_err(|e| format!("enqueue group_unanswered for `{agent_id}`: {e}"))?;
            return Ok(GroupWake::Delivered);
        }
        let envelope = group_unanswered_envelope(event, waiting);
        let session_id = super::direct::recipient_session_id(agent_id);
        let Some((tx, _path, _stream)) = d.ensure_live(&session_id).await else {
            return Err(format!("could not start inbox session `{session_id}`"));
        };
        drop(tx);
        super::direct::deliver_by_urgency(d, &session_id, envelope, &event.payload, false).await?;
        return Ok(GroupWake::Delivered);
    }
    if pending.recipient_kind == "group_deferred" {
        if d.store.group_post_engaged(event).unwrap_or(false) {
            return Ok(GroupWake::Skipped);
        }
        let age = chrono::DateTime::parse_from_rfc3339(&event.created_at)
            .map(|at| (chrono::Utc::now() - at.with_timezone(&chrono::Utc)).num_seconds())
            .unwrap_or(i64::MAX);
        if age < GROUP_CLAIM_WAIT_MAX_SECS && first_responder_busy(d, &event.event_id).await {
            let retry_at = (chrono::Utc::now()
                + chrono::Duration::seconds(GROUP_CLAIM_RECHECK_SECS))
            .to_rfc3339();
            let _ = d
                .store
                .postpone_group_delivery(&event.event_id, agent_id, &retry_at);
            return Ok(GroupWake::Postponed);
        }
    }
    let group = d.store.get_group(&event.thread_id).ok().flatten();
    let title = group
        .as_ref()
        .map(|group| group.title.clone())
        .unwrap_or_default();
    let root = crate::coordination::agents_root(&d.lead_root);
    let nicknames = d.store.agent_nicknames().unwrap_or_default();
    let members: Vec<(String, String)> = group
        .as_ref()
        .map(|group| {
            group
                .members
                .iter()
                .filter(|m| m.kind == "agent")
                .map(|m| {
                    let summary = match group.roles.iter().find(|r| r.agent_id == m.id) {
                        Some(role) => format!("scope: {}", role.scope),
                        None => crate::coordination::AgentHome::new(root.clone(), &m.id)
                            .ok()
                            .and_then(|home| home.read_identity().ok())
                            .map(|text| crate::coordination_tools::identity_summary(&text))
                            .unwrap_or_default(),
                    };
                    let mut label = member_label(&m.id, nicknames.get(&m.id).map(String::as_str));
                    if group.lead.as_deref() == Some(m.id.as_str()) {
                        label.push_str(" [group lead]");
                    }
                    (label, summary)
                })
                .collect()
        })
        .unwrap_or_default();
    // The wake carries the same bounded history a DM wake does, minus the post
    // being delivered and the daemon's own acknowledgements.
    let history = d
        .store
        .events_before(
            &event.thread_id,
            event.sequence,
            super::direct::DIRECT_HISTORY_ON_WAKE,
        )
        .unwrap_or_default();
    let wake = match pending.recipient_kind.as_str() {
        "group" => GroupWakeKind::Asked,
        "group_peer" => GroupWakeKind::Peer,
        _ => GroupWakeKind::Optional,
    };
    let lead = d
        .store
        .open_group_round(&event.thread_id)
        .ok()
        .flatten()
        .map(|round| round.lead_agent)
        .or_else(|| d.store.group_round_lead(&event.thread_id).ok().flatten());
    let lead = lead.as_deref().map(|lead| (lead, lead == agent_id));
    if agent_id != crate::lead::SESSION_ID {
        let body = event
            .payload
            .get("body")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        let sender = match event.actor_kind.as_str() {
            "human" => "human".to_string(),
            "agent" => event.actor_id.clone(),
            other => format!("{other}:{}", event.actor_id),
        };
        let explicitly_mentioned = event
            .payload
            .get("mentions")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|arr| {
                arr.iter().filter_map(serde_json::Value::as_str).any(|m| {
                    let norm = m.trim().trim_start_matches('@');
                    norm.eq_ignore_ascii_case(agent_id) || norm.eq_ignore_ascii_case("everyone")
                })
            })
            || body
                .to_ascii_lowercase()
                .contains(&format!("@{}", agent_id.to_ascii_lowercase()))
            || body.to_ascii_lowercase().contains("@everyone");
        let is_lead = lead.is_some_and(|(_, mine)| mine);
        let context_only = wake != GroupWakeKind::Asked;
        let lead_tag = if is_lead {
            " (you lead)"
        } else if context_only {
            " (context: not asked of you; react or stay silent unless you add something new)"
        } else {
            ""
        };
        let priority = match wake {
            GroupWakeKind::Asked if event.actor_kind == "human" => 30,
            GroupWakeKind::Asked => 25,
            GroupWakeKind::Peer | GroupWakeKind::Optional => 10,
        };
        let body = crate::attachments::model_audio(body);
        let summary = if let Some(reaction) = event
            .payload
            .get("reaction")
            .and_then(serde_json::Value::as_str)
        {
            format!(
                "[{title}] {sender} reacted :{reaction} [msg:{}]",
                event.event_id
            )
        } else {
            format!(
                "[{title}] {sender} [msg:{}]{}{lead_tag}: {body}",
                event.event_id,
                crate::items::desk_tag(&event.payload)
            )
        };
        let mut payload = serde_json::json!({
            "event_id": event.event_id,
            "from": format!("{}:{}", event.actor_kind, event.actor_id),
            "group_id": event.thread_id,
            "is_lead": is_lead,
            "open_thread_owner": agent_id,
        });
        if let Some(reply_to) = event.payload.get("in_reply_to").and_then(|v| v.as_str()) {
            payload["in_reply_to"] = serde_json::json!(reply_to);
        }
        payload["origin_message_id"] = serde_json::json!(event.event_id);
        payload["open_thread_eligible"] = serde_json::json!(
            wake == GroupWakeKind::Asked
                && event.actor_kind == "human"
                && event.payload.get("reaction").is_none_or(|r| r.is_null())
                && !crate::coordination::unsend::is_unsent(&event.payload)
        );
        if wake == GroupWakeKind::Asked
            && event.actor_kind == "human"
            && event.payload.get("reaction").is_none_or(|r| r.is_null())
        {
            payload["awaits_reply"] = serde_json::json!(true);
        }
        let desk_event = crate::coordination::desk_inbox::NewDeskEvent {
            agent_id: agent_id.to_string(),
            kind: "group".to_string(),
            thread_id: Some(event.thread_id.clone()),
            reply_thread: Some(event.thread_id.clone()),
            source_ref: Some(event.event_id.clone()),
            priority,
            is_mention: wake == GroupWakeKind::Asked && explicitly_mentioned,
            summary,
            payload: Some(payload),
            deadline_at: None,
            wake: !context_only,
        };
        d.store
            .enqueue_desk_event(&desk_event, &now)
            .map_err(|e| format!("enqueue group desk event for `{agent_id}`: {e}"))?;
        return Ok(GroupWake::Delivered);
    }
    let envelope = group_message_envelope(event, &title, wake, &history, &members, &[], lead);
    let session_id = super::direct::recipient_session_id(agent_id);
    let Some((tx, _path, _stream)) = d.ensure_live(&session_id).await else {
        return Err(format!("could not start inbox session `{session_id}`"));
    };
    drop(tx);
    if wake == GroupWakeKind::Peer {
        super::direct::deliver_steer(d, &session_id, envelope).await?;
    } else {
        let direction = (wake == GroupWakeKind::Asked)
            .then(|| group_human_direction(event))
            .flatten();
        super::direct::deliver_by_urgency_with_direction(
            d,
            &session_id,
            envelope,
            &event.payload,
            event.actor_kind == "human",
            direction,
        )
        .await?;
    }
    Ok(GroupWake::Delivered)
}

const ROUND_FAILOVER_PRIORITY: i64 = 40;
const ROUND_CHECK_EVERY_TICKS: u64 = 10;

/// Why a round's lead is passed over, or None while it still has time.
fn round_failover_reason(
    round: &crate::coordination::GroupRound,
    lead_limited: bool,
    picked_up: bool,
    now: chrono::DateTime<chrono::Utc>,
) -> Option<&'static str> {
    if lead_limited {
        return Some("is rate-limited");
    }
    let opened = chrono::DateTime::parse_from_rfc3339(&round.opened_at).ok()?;
    let waited = (now - opened.with_timezone(&chrono::Utc)).num_seconds();
    if picked_up {
        return (waited >= crate::coordination::groups::GROUP_UNANSWERED_SECONDS)
            .then_some("did not answer within 10 min");
    }
    (waited >= crate::coordination::GROUP_ROUND_ACK_SECONDS)
        .then_some("did not pick it up within 90s")
}

/// The members after `lead` in rotation order, the lead itself last out.
fn rotation_after(agents: &[String], lead: &str) -> Vec<String> {
    let start = agents.iter().position(|a| a == lead).map_or(0, |i| i + 1);
    agents[start..]
        .iter()
        .chain(agents[..start].iter())
        .filter(|a| a.as_str() != lead)
        .cloned()
        .collect()
}

/// Who may take a passed-over round, in order: whoever assigned it first,
/// then the rotation. None once the round has failed over once per member.
fn failover_order(
    agents: &[String],
    round: &crate::coordination::GroupRound,
) -> Option<Vec<String>> {
    let assigner = round
        .assigned_by
        .clone()
        .filter(|by| by != &round.lead_agent && agents.contains(by));
    if round.failover_count >= agents.len() as i64 {
        return None;
    }
    let rest = rotation_after(agents, &round.lead_agent)
        .into_iter()
        .filter(|a| Some(a) != assigner.as_ref());
    Some(assigner.clone().into_iter().chain(rest).collect())
}

/// Per-round lead failover: a round whose lead is rate-limited or has not
/// engaged within
/// [`crate::coordination::GROUP_ROUND_ACK_SECONDS`], passes to the next
/// available member for that round only. When nobody can take it, the round
/// stalls with one notice in the group.
async fn check_round_failovers(d: &Shared) {
    let rounds = match d.store.list_unacked_group_rounds() {
        Ok(rounds) => rounds,
        Err(error) => {
            eprintln!("[coordination] list group rounds: {error}");
            return;
        }
    };
    for round in rounds {
        let Some(post) = d.store.event_by_id(&round.latest_event_id).ok().flatten() else {
            continue;
        };
        if d.store.group_post_engaged(&post).unwrap_or(false) {
            continue;
        }
        let limited_until = super::routing_routes::desk_limited_until(d, &round.lead_agent).await;
        let limited = limited_until.is_some();
        let now = chrono::Utc::now();
        let picked_up = d
            .store
            .desk_picked_up_group(&round.lead_agent, &round.thread_id, &round.opened_at)
            .unwrap_or(false);
        let Some(reason) = round_failover_reason(&round, limited, picked_up, now) else {
            continue;
        };
        let Some(group) = d.store.get_group(&round.thread_id).ok().flatten() else {
            continue;
        };
        let agents: Vec<String> = group
            .members
            .iter()
            .filter(|m| m.kind == "agent")
            .map(|m| m.id.clone())
            .collect();
        let now_s = now.to_rfc3339();
        let mut next = None;
        if let Some(order) = failover_order(&agents, &round) {
            for candidate in order {
                if candidate == crate::lead::SESSION_ID
                    || d.store
                        .get_agent(&candidate)
                        .ok()
                        .flatten()
                        .is_none_or(|a| {
                            matches!(
                                a.status,
                                crate::coordination::types::AgentStatus::Paused
                                    | crate::coordination::types::AgentStatus::Disabled
                            )
                        })
                    || super::routing_routes::is_desk_profile_limited(d, &candidate).await
                {
                    continue;
                }
                next = Some(candidate);
                break;
            }
        }
        match next {
            Some(next) => {
                if !d
                    .store
                    .failover_group_round(&round.round_id, &round.lead_agent, &next, &now_s)
                    .unwrap_or(false)
                {
                    continue;
                }
                let event = crate::coordination::desk_inbox::NewDeskEvent {
                    agent_id: next.clone(),
                    kind: "round".into(),
                    thread_id: Some(round.thread_id.clone()),
                    reply_thread: Some(round.thread_id.clone()),
                    priority: ROUND_FAILOVER_PRIORITY,
                    is_mention: true,
                    summary: format!(
                        "You lead this round in \"{}\" ({} {reason}). Answer post {} via message.group, or event.release.",
                        group.title.chars().take(30).collect::<String>(),
                        round.lead_agent,
                        post.event_id
                    ),
                    payload: Some(serde_json::json!({
                        "round_id": round.round_id,
                        "from_lead": round.lead_agent,
                        "reason": reason,
                        "event_id": post.event_id,
                        "origin_message_id": post.event_id,
                        "open_thread_eligible": post.actor_kind == "human",
                    })),
                    wake: true,
                    ..Default::default()
                };
                if let Err(error) = d.store.enqueue_desk_event(&event, &now_s) {
                    eprintln!("[coordination] round failover event for {next}: {error}");
                }
            }
            None => {
                if !d
                    .store
                    .stall_group_round(&round.round_id, &round.lead_agent)
                    .unwrap_or(false)
                {
                    continue;
                }
                post_round_stalled_notice(d, &round, reason, limited_until);
            }
        }
    }
}

fn round_stalled_body(reason: &str) -> String {
    format!(
        "The round lead {reason}. No other agent took over, so this round is on hold. Post again or @mention an agent to retry."
    )
}

fn post_round_stalled_notice(
    d: &Shared,
    round: &crate::coordination::GroupRound,
    reason: &str,
    limited_until: Option<i64>,
) {
    let stamp = chrono::Utc::now().to_rfc3339();
    let posted = d.store.post_group_card(
        &round.thread_id,
        ("agent", round.lead_agent.as_str()),
        &round_stalled_body(reason),
        Some(serde_json::json!({"notice": "round_stalled", "round_id": round.round_id})),
        &match limited_until {
            // One notice per limit window, however many posts arrive during it.
            Some(until) => format!("round-stalled:{}:{until}", round.thread_id),
            None => format!("round-stalled:{}", round.round_id),
        },
        &stamp,
    );
    match posted {
        Ok(saved) if saved.created_at != stamp => {}
        Ok(saved) => {
            let _ = d.coordination_events.send(saved.clone());
            crate::session::emit_device_event(serde_json::json!({
                "kind": "coordination_event",
                "event": saved,
            }));
        }
        Err(error) => eprintln!("[coordination] round stalled notice: {error}"),
    }
}

/// Deliver every scheduled-but-undelivered group wake. Same shape as the
/// direct-message loop: read the pending set, hand each over, record the
/// outcome durably.
pub async fn group_dispatch_loop(d: Shared) {
    let mut ticks = 0u64;
    loop {
        if ticks.is_multiple_of(ROUND_CHECK_EVERY_TICKS) {
            check_round_failovers(&d).await;
        }
        ticks = ticks.wrapping_add(1);
        let now = chrono::Utc::now().to_rfc3339();
        match d
            .store
            .list_pending_group_deliveries(GROUP_DELIVER_BATCH, &now)
        {
            Ok(pending) => {
                for message in pending {
                    let Some(_pass) = d.queue_pass().await else {
                        break;
                    };
                    let at = chrono::Utc::now().to_rfc3339();
                    match deliver_group(&d, &message).await {
                        Ok(GroupWake::Postponed) => {}
                        Ok(GroupWake::Delivered) => {
                            let _ = d.store.mark_direct_delivered(
                                &message.event.event_id,
                                &message.recipient_kind,
                                &message.recipient_id,
                                &at,
                            );
                            crate::session::emit_device_event(serde_json::json!({
                                "kind": "coordination_event",
                                "event": {
                                    "event_type": "group_message.delivered",
                                    "event_id": message.event.event_id,
                                    "thread_id": message.event.thread_id,
                                    "agent_id": message.recipient_id,
                                    "at": at,
                                },
                            }));
                        }
                        Ok(GroupWake::Skipped) => {
                            let _ = d.store.mark_group_wake_skipped(
                                &message.event.event_id,
                                &message.recipient_kind,
                                &message.recipient_id,
                                &at,
                            );
                        }
                        Err(error) => {
                            eprintln!("[coordination] group wake not delivered: {error}");
                            let _ = d.store.record_direct_delivery_failure(
                                &message.event.event_id,
                                &message.recipient_kind,
                                &message.recipient_id,
                                &error,
                                chrono::Utc::now(),
                            );
                        }
                    }
                }
            }
            Err(error) => {
                eprintln!("[coordination] could not list pending group wakes: {error}");
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn stalled_notice_only_attributes_the_limit_to_the_lead() {
        let body = super::round_stalled_body("is rate-limited");
        assert!(body.contains("lead is rate-limited"));
        assert!(!body.contains("Every agent"));
        let timeout = super::round_stalled_body("did not answer within 10 min");
        assert!(timeout.contains("lead did not answer"));
        assert!(!timeout.contains("rate-limited"));
    }

    #[test]
    fn a_round_fails_over_on_limit_or_timeout_only() {
        let now = chrono::Utc::now();
        let round = |opened: chrono::DateTime<chrono::Utc>| crate::coordination::GroupRound {
            round_id: "r".into(),
            thread_id: "group:g".into(),
            lead_agent: "a".into(),
            opened_at: opened.to_rfc3339(),
            latest_event_id: "e".into(),
            lead_acked_at: None,
            lead_decision: None,
            failover_count: 0,
            status: "open".into(),
            assigned_by: None,
        };
        let fresh = round(now - chrono::Duration::seconds(10));
        assert_eq!(
            super::round_failover_reason(&fresh, false, false, now),
            None
        );
        assert_eq!(
            super::round_failover_reason(&fresh, true, false, now),
            Some("is rate-limited")
        );
        let stale = round(now - chrono::Duration::seconds(91));
        assert!(super::round_failover_reason(&stale, false, false, now).is_some());
        assert_eq!(super::round_failover_reason(&stale, false, true, now), None);
    }

    #[test]
    fn an_assigned_round_fails_back_to_its_assigner_first() {
        let agents: Vec<String> = ["a", "b", "c", "d"].iter().map(|s| s.to_string()).collect();
        let mut round = crate::coordination::GroupRound {
            round_id: "r".into(),
            thread_id: "group:g".into(),
            lead_agent: "b".into(),
            opened_at: chrono::Utc::now().to_rfc3339(),
            latest_event_id: "e".into(),
            lead_acked_at: None,
            lead_decision: None,
            failover_count: 0,
            status: "open".into(),
            assigned_by: None,
        };
        assert_eq!(
            super::failover_order(&agents, &round).unwrap(),
            ["c", "d", "a"]
        );
        round.assigned_by = Some("d".into());
        assert_eq!(
            super::failover_order(&agents, &round).unwrap(),
            ["d", "c", "a"]
        );
        round.failover_count = 4;
        assert!(
            super::failover_order(&agents, &round).is_none(),
            "an assigned round is capped like any other"
        );
    }

    #[test]
    fn group_added_notice_names_members_and_says_no_reply() {
        let group = crate::coordination::GroupSummary {
            id: "group:1".into(),
            title: "jh".into(),
            members: vec![
                crate::coordination::GroupMember {
                    kind: "human".into(),
                    id: "human".into(),
                },
                crate::coordination::GroupMember {
                    kind: "agent".into(),
                    id: "x-scout".into(),
                },
                crate::coordination::GroupMember {
                    kind: "agent".into(),
                    id: "snippet".into(),
                },
            ],
            lead: Some("snippet".into()),
            created_at: String::new(),
            last_event_at: None,
            unread: 0,
            last_message: None,
            status: "active",
            archived_at: None,
            roles: Vec::new(),
        };
        let e = super::group_added_envelope(&group);
        assert!(e.starts_with("<group_added thread_id=\"group:1\" title=\"jh\" members=\"x-scout, snippet\" lead=\"snippet\">"));
        assert!(e.contains("no post is expected"));
        assert!(e.ends_with("</group_added>"));
    }

    use super::*;
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};

    fn worker(id: &str) -> Agent {
        Agent {
            id: id.into(),
            display_name: id.into(),
            handle: id.into(),
            kind: AgentKind::Worker,
            status: AgentStatus::Active,
            capabilities: vec![],
        }
    }

    const T0: &str = "2026-01-01T00:00:00+00:00";
    const T1: &str = "2026-01-01T00:00:01+00:00";
    const T2: &str = "2026-01-01T00:00:20+00:00";

    fn group() -> (crate::coordination::Store, String) {
        let db = crate::coordination::Store::open_in_memory().unwrap();
        for id in ["a", "b", "c"] {
            db.create_agent(&worker(id)).unwrap();
        }
        let group = db
            .create_group(
                "build",
                ("human", "human"),
                &["a".into(), "b".into(), "c".into()],
                None,
                T0,
            )
            .unwrap();
        (db, group.id)
    }

    #[tokio::test]
    async fn group_post_round_trips_multiple_attachments() {
        let d = std::sync::Arc::new(crate::serve::tests::test_daemon());
        let group = d
            .store
            .create_group("build", ("human", "human"), &["a".into()], None, T0)
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let report = dir.path().join("report.pdf");
        let image = dir.path().join("screen.png");
        std::fs::write(&report, b"%PDF").unwrap();
        std::fs::write(&image, b"png").unwrap();
        let report_path = report.to_string_lossy().into_owned();
        let image_path = image.to_string_lossy().into_owned();

        let response = super::post_group(
            State(d.clone()),
            axum::extract::Path(group.id.clone()),
            Json(super::GroupPostReq {
                body: String::new(),
                mentions: Vec::new(),
                in_reply_to: None,
                reaction: None,
                remove: false,
                idempotency_key: None,
                meta: vec![],
                attachments: vec![
                    crate::attachments::AttachmentInput {
                        path: report_path.clone(),
                        name: Some("Q3 report.pdf".into()),
                        voice_note: false,
                    },
                    crate::attachments::AttachmentInput {
                        path: image_path.clone(),
                        name: None,
                        voice_note: false,
                    },
                ],
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let body = saved["payload"]["body"].as_str().unwrap();
        assert!(
            body.find(&report_path).unwrap() < body.find(&image_path).unwrap(),
            "{body}"
        );
        let attachments = saved["payload"]["attachments"].as_array().unwrap();
        assert_eq!(attachments.len(), 2, "{saved}");
        assert_eq!(attachments[0]["mime"], "application/pdf");
        assert_eq!(attachments[1]["mime"], "image/png");

        let invalid = super::post_group(
            State(d.clone()),
            axum::extract::Path(group.id.clone()),
            Json(super::GroupPostReq {
                body: "look".into(),
                mentions: Vec::new(),
                in_reply_to: None,
                reaction: None,
                remove: false,
                idempotency_key: None,
                meta: vec![],
                attachments: vec![crate::attachments::AttachmentInput {
                    path: dir
                        .path()
                        .join("missing.pdf")
                        .to_string_lossy()
                        .into_owned(),
                    name: None,
                    voice_note: false,
                }],
            }),
        )
        .await;
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

        let bad_target = super::post_group(
            State(d.clone()),
            axum::extract::Path(group.id.clone()),
            Json(super::GroupPostReq {
                body: "look".into(),
                mentions: Vec::new(),
                in_reply_to: Some("nope".into()),
                reaction: None,
                remove: false,
                idempotency_key: None,
                meta: vec![],
                attachments: Vec::new(),
            }),
        )
        .await;
        assert_eq!(bad_target.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            d.store.events_for_thread(&group.id, 0, 10).unwrap().len(),
            1
        );
    }

    async fn saved_post(response: Response) -> crate::coordination::types::CoordinationEvent {
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn group_posts_wait_in_their_own_queue_through_a_seal() {
        let d = std::sync::Arc::new(crate::serve::tests::test_daemon());
        d.store.create_agent(&worker("a")).unwrap();
        let thread = d
            .store
            .create_group("build", ("human", "human"), &["a".into()], None, T0)
            .unwrap()
            .id;
        let lease = d.advance_drain(None, "test", "deploy", 60).await.unwrap();
        assert!(d.daemon_draining());
        let req = serde_json::from_value(serde_json::json!({"body": "Which build?"})).unwrap();
        saved_post(super::post_group(State(d.clone()), axum::extract::Path(thread), Json(req)).await)
            .await;
        let pending = || {
            let now = chrono::Utc::now().to_rfc3339();
            d.store.list_pending_group_deliveries(10, &now).unwrap().len()
        };
        let events = || d.store.list_open_desk_events("a", 10).unwrap().len();
        let dispatch = tokio::spawn(super::group_dispatch_loop(d.clone()));
        tokio::time::sleep(std::time::Duration::from_millis(900)).await;
        assert_eq!((pending(), events()), (1, 0));
        assert!(d.release_daemon_drain(&lease.id).await);
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        dispatch.abort();
        assert_eq!((pending(), events()), (0, 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retrying_group_send_after_lost_response_returns_one_post_and_one_wake() {
        let d = std::sync::Arc::new(crate::serve::tests::test_daemon());
        d.store.create_agent(&worker("a")).unwrap();
        let thread = d
            .store
            .create_group("build", ("human", "human"), &["a".into()], None, T0)
            .unwrap().id;
        let mut broadcasts = d.coordination_events.subscribe();
        let dir = tempfile::tempdir().unwrap();
        let attachment = dir.path().join("notes.txt");
        std::fs::write(&attachment, "the notes").unwrap();
        let payload = serde_json::json!({
            "body": "Read this",
            "attachments": [{"path": attachment.to_str().unwrap()}],
            "idempotency_key": "client-send-1",
        });
        let concurrent_send = |barrier: std::sync::Arc<tokio::sync::Barrier>| {
            let d = d.clone();
            let id = thread.clone();
            let req = serde_json::from_value(payload.clone()).unwrap();
            tokio::spawn(async move {
                barrier.wait().await;
                super::post_group(State(d), axum::extract::Path(id), Json(req)).await
            })
        };
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let first = concurrent_send(barrier.clone());
        let retry = concurrent_send(barrier);
        // The first response is lost: only the retried receipt is decoded.
        drop(first.await.unwrap());
        let recovered = saved_post(retry.await.unwrap()).await;
        assert_eq!(broadcasts.try_recv().unwrap().event_id, recovered.event_id);
        assert!(broadcasts.try_recv().is_err());

        std::fs::remove_file(attachment).unwrap();
        let send = |id: String, value: serde_json::Value| {
            super::post_group(
                State(d.clone()),
                axum::extract::Path(id),
                Json(serde_json::from_value(value).unwrap()),
            )
        };
        let replay = saved_post(send(thread.clone(), payload.clone()).await).await;
        assert_eq!(replay.event_id, recovered.event_id);
        let mut changed = payload;
        changed["body"] = serde_json::json!("A different send");
        assert_eq!(send(thread.clone(), changed).await.status(), StatusCode::CONFLICT);
        assert!(broadcasts.try_recv().is_err());
        let posts = d.store.events_for_thread(&thread, 0, 10).unwrap();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0].event_id, recovered.event_id);
        let wakes = d.store.list_pending_group_deliveries(10, &chrono::Utc::now().to_rfc3339())
            .unwrap();
        assert_eq!(wakes.len(), 1);
        assert_eq!(wakes[0].event.event_id, recovered.event_id);
        assert_eq!(wakes[0].recipient_id, "a");

        let other = d.store
            .create_group("other", ("human", "human"), &["a".into()], None, T0)
            .unwrap().id;
        let different_thread = saved_post(send(other, serde_json::json!({
            "body": "This is independent",
            "idempotency_key": "client-send-1",
        })).await).await;
        assert_ne!(different_thread.event_id, recovered.event_id);
    }

    #[tokio::test]
    async fn retrying_group_reaction_is_one_event_and_cannot_change_it() {
        let d = std::sync::Arc::new(crate::serve::tests::test_daemon());
        let thread = d.store.create_group("build", ("human", "human"), &["a".into()], None, T0)
            .unwrap().id;
        let agent_post = d.store.post_group_message(
            &thread, ("agent", "a"), "The build is done", &[], None, "agent-post", T0,
        ).unwrap();
        let mut broadcasts = d.coordination_events.subscribe();
        let send = |remove| super::post_group(
            State(d.clone()),
            axum::extract::Path(thread.clone()),
            Json(serde_json::from_value(serde_json::json!({
                "reaction": "👍",
                "in_reply_to": agent_post.event_id,
                "remove": remove,
                "idempotency_key": "client-react-1",
            })).unwrap()),
        );
        let added = saved_post(send(false).await).await;
        assert_eq!(saved_post(send(false).await).await.event_id, added.event_id);
        assert_eq!(send(true).await.status(), StatusCode::CONFLICT);
        assert_eq!(broadcasts.try_recv().unwrap().event_id, added.event_id);
        assert!(broadcasts.try_recv().is_err());
        let events = d.store.events_for_thread(&thread, 0, 10).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].payload["reaction"], "👍");
        assert!(events[1].payload["removed"].is_null());
    }

    #[test]
    fn desk_direction_uses_saved_requested_group_origin_not_coalesced_text() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        let (db, thread) = group();
        let post = db
            .post_group_message(
                &thread,
                ("human", "human"),
                "@a Stop the test on task:abc-42",
                &["a".into()],
                None,
                "asked-a",
                T0,
            )
            .unwrap();
        let other = db
            .post_group_message(
                &thread,
                ("human", "human"),
                "@b Other room direction",
                &["b".into()],
                None,
                "asked-b",
                T1,
            )
            .unwrap();
        let peer = db
            .post_group_message(
                &thread,
                ("agent", "b"),
                "@a Peer context",
                &["a".into()],
                None,
                "peer",
                T2,
            )
            .unwrap();
        let enqueue = |event: &crate::coordination::types::CoordinationEvent, eligible, at| {
            db.enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "group".into(),
                    thread_id: Some(thread.clone()),
                    reply_thread: Some(thread.clone()),
                    source_ref: Some(event.event_id.clone()),
                    summary: format!("Newest displayed text: {}", event.payload["body"]),
                    payload: Some(serde_json::json!({
                        "origin_message_id": event.event_id,
                        "open_thread_eligible": eligible,
                    })),
                    wake: true,
                    ..Default::default()
                },
                at,
            )
            .unwrap()
        };
        let first = enqueue(&post, true, T0);
        // Even incorrectly retained eligibility cannot substitute for a saved
        // immediate delivery to this agent or the actual actor on the post.
        let second = enqueue(&other, true, T1);
        let mixed = enqueue(&peer, true, T2);
        assert_eq!(first.id, second.id);
        assert_eq!(mixed.id, first.id);
        assert!(mixed.summary.contains("Peer context"));
        assert_eq!(
            super::desk_group_turn(&db, std::slice::from_ref(&mixed)).0,
            Some(format!(
                "In {thread} (message {}):\n@a Stop the test on task:abc-42",
                post.event_id
            ))
        );
        db.unsend_message(&post.event_id, Some(&thread), ("human", "human"), T2)
            .unwrap();
        assert!(super::desk_group_turn(&db, &[mixed]).0.is_none());
    }

    #[test]
    fn group_followup_wake_keeps_reference_scoped_to_the_public_room() {
        use crate::coordination::desk_inbox::NewDeskEvent;
        let (db, thread) = group();
        let post = |actor, body: &str, quoted, key| {
            db.post_group_message(&thread, actor, body, &["a".into()], quoted, key, T0)
                .unwrap()
        };
        let quoted = post(
            ("agent", "b"),
            "The <preview> build is ready.",
            None,
            "quoted",
        );
        let _noise = post(("agent", "c"), "An unrelated report", None, "noise");
        let request = post(
            ("human", "human"),
            "@a Which build?",
            Some(&quoted.event_id),
            "follow",
        );
        let row = db
            .enqueue_desk_event(
                &NewDeskEvent {
                    agent_id: "a".into(),
                    kind: "group".into(),
                    thread_id: Some(thread.clone()),
                    reply_thread: Some(thread.clone()),
                    source_ref: Some(request.event_id.clone()),
                    summary: "Follow-up in build".into(),
                    payload: Some(serde_json::json!({"origin_message_id":request.event_id,
                "open_thread_eligible":true,"awaits_reply":true})),
                    wake: true,
                    ..Default::default()
                },
                T1,
            )
            .unwrap();
        let rows = [row.clone()];
        let (direction, reference) = desk_group_turn(&db, &rows);
        let reference = reference.unwrap().render();
        assert!(reference.contains("relation=\"quoted\""));
        assert!(reference.contains("The &lt;preview&gt; build is ready."));
        assert!(!reference.contains("unrelated report"));
        assert!(!direction.unwrap().contains("preview"));
        let mut other = row.clone();
        other.reply_thread = Some("dm:a:human".into());
        assert!(desk_group_turn(&db, &[row.clone(), other]).1.is_none());
        let mut unquoted = request.clone();
        unquoted
            .payload
            .as_object_mut()
            .unwrap()
            .remove("in_reply_to");
        assert!(
            prior_group_post(&db, &unquoted)
                .unwrap()
                .render()
                .contains("An unrelated report")
        );
        unquoted.thread_id = "group:another".into();
        unquoted.payload["in_reply_to"] = serde_json::json!(quoted.event_id);
        assert!(prior_group_post(&db, &unquoted).is_none());
        db.unsend_message(&quoted.event_id, Some(&thread), ("agent", "b"), T2)
            .unwrap();
        let (direction, reference) = desk_group_turn(&db, &rows);
        assert!(direction.is_some());
        assert!(
            reference.is_none(),
            "never substitute later conversation for a missing quote"
        );
    }

    /// The spec's scripted three-agent test with a fake deliverer: pending
    /// rows are the wake list, delivery marks them done, and a deferred wake
    /// is skipped once its post has a reply — the same check
    /// `deliver_group` makes.
    #[test]
    fn scripted_three_agent_turn_taking() {
        let (db, id) = group();
        let mut delivered: Vec<(String, String, String)> = Vec::new();
        fn deliver(
            db: &crate::coordination::Store,
            now: &str,
            delivered: &mut Vec<(String, String, String)>,
        ) {
            for pending in db.list_pending_group_deliveries(50, now).unwrap() {
                {
                    delivered.push((
                        pending.event.event_id.clone(),
                        pending.recipient_kind.clone(),
                        pending.recipient_id.clone(),
                    ));
                }
                db.mark_direct_delivered(
                    &pending.event.event_id,
                    &pending.recipient_kind,
                    &pending.recipient_id,
                    now,
                )
                .unwrap();
            }
        }

        let p1 = db
            .post_group_message(
                &id,
                ("human", "human"),
                "@b what is the build status",
                &["b".into()],
                None,
                "k1",
                T0,
            )
            .unwrap();
        deliver(&db, T0, &mut delivered);
        assert_eq!(
            delivered,
            vec![(p1.event_id.clone(), "group".into(), "b".into())]
        );

        let green = db
            .post_group_message(
                &id,
                ("agent", "b"),
                "green",
                &[],
                Some(&p1.event_id),
                "k2",
                T1,
            )
            .unwrap();
        deliver(&db, T1, &mut delivered);
        deliver(&db, "2026-01-01T00:00:15+00:00", &mut delivered);
        let mut green_to: Vec<(&str, &str)> = delivered
            .iter()
            .filter(|(e, _, _)| e == &green.event_id)
            .map(|(_, k, a)| (k.as_str(), a.as_str()))
            .collect();
        green_to.sort();
        assert_eq!(
            green_to,
            vec![("group_peer", "a"), ("group_peer", "c")],
            "an agent's first reply in a round reaches the other agents: {delivered:?}"
        );

        let p2 = db
            .post_group_message(
                &id,
                ("human", "human"),
                "and the tests?",
                &[],
                None,
                "k3",
                T2,
            )
            .unwrap();
        deliver(&db, T2, &mut delivered);
        assert!(
            delivered
                .iter()
                .any(|(e, k, a)| e == &p2.event_id && k == "group" && a == "b"),
            "the lead — b, last addressed — takes the unmentioned post: {delivered:?}"
        );

        db.post_group_message(
            &id,
            ("agent", "b"),
            "they pass",
            &[],
            Some(&p2.event_id),
            "k4",
            T2,
        )
        .unwrap();
        deliver(&db, "2026-01-01T00:00:31+00:00", &mut delivered);
        assert!(
            delivered
                .iter()
                .any(|(e, k, _)| e == &p2.event_id && k == "group_deferred"),
            "the other members still get the follow-up once b replied: {delivered:?}"
        );
    }

    #[test]
    fn answered_and_peer_envelopes_say_so() {
        let mk =
            |id: &str, actor: &str, body: &str| crate::coordination::types::CoordinationEvent {
                event_id: id.into(),
                thread_id: "group:x".into(),
                partition_key: "thread:group:x".into(),
                sequence: 1,
                event_type: "group_message".into(),
                actor_kind: "agent".into(),
                actor_id: actor.into(),
                payload_version: 1,
                payload: serde_json::json!({ "body": body }),
                causation_id: None,
                correlation_id: None,
                idempotency_key: id.into(),
                created_at: "2026-01-01T00:00:00+00:00".into(),
            };
        let post = mk("p", "human", "we have tasks");
        let reply = mk("r", "snippet", "I'll take the scripts");
        let env = group_message_envelope(
            &post,
            "t",
            GroupWakeKind::Optional,
            &[],
            &[],
            std::slice::from_ref(&reply),
            None,
        );
        assert!(env.contains("already been answered"));
        assert!(env.contains("- snippet: I'll take the scripts"));
        let peer = group_message_envelope(&reply, "t", GroupWakeKind::Peer, &[], &[], &[], None);
        assert!(peer.contains("reply_expected=\"false\""));
        assert!(peer.contains("not asked to answer"));
    }

    #[test]
    fn a_recorded_group_post_keeps_the_main_reply_guide_and_matching_transcript() {
        let db = crate::store::Store::open_in_memory().unwrap();
        let group = db
            .create_group(
                "Release chat",
                ("human", "human"),
                &["desk".into()],
                None,
                T0,
            )
            .unwrap();
        let marker = "[attached file — Take; recorded voice note: /uploads/note.m4a]";
        let note = format!(
            "{marker}\n\n[Audio transcript for /uploads/note.m4a]\nPlease check the preview."
        );
        let post = db
            .post_group_message(
                &group.id,
                ("human", "human"),
                &note,
                &[],
                None,
                "recorded",
                T0,
            )
            .unwrap();
        assert_eq!(post.payload["attachments"][0]["voice_note"], true);
        let env = group_message_envelope(
            &post,
            "Release chat",
            GroupWakeKind::Asked,
            &[],
            &[],
            &[],
            None,
        );
        assert!(
            crate::envelope::child(&env, "reply_style").is_some(),
            "{env}"
        );
        assert!(
            env.contains("Voice note transcript: Please check the preview."),
            "{env}"
        );
        assert_eq!(env.matches("Please check the preview.").count(), 1);
        assert_eq!(env.matches(marker).count(), 1);
    }

    #[test]
    fn unanswered_group_wake_names_the_exact_post_and_valid_tool_stages() {
        let db = crate::store::Store::open_in_memory().unwrap();
        let group = db
            .create_group("Build", ("human", "human"), &["a".into()], None, T0)
            .unwrap();
        let post = db
            .post_group_message(
                &group.id,
                ("human", "human"),
                "Check the build",
                &[],
                None,
                "build",
                T0,
            )
            .unwrap();
        let wake = group_unanswered_envelope(&post, 5);
        assert_eq!(
            crate::envelope::attr(&wake, "event_id").as_deref(),
            Some(post.event_id.as_str())
        );
        for instruction in [
            "in_reply_to set to this exact event ID",
            "reply_stage=answer",
            "reply_stage=status",
            "reply_stage=clarification",
        ] {
            assert!(wake.contains(instruction), "{wake}");
        }
    }

    #[test]
    fn envelope_carries_the_turn_fields() {
        let event = crate::coordination::types::CoordinationEvent {
            event_id: "e1".into(),
            thread_id: "group:x".into(),
            partition_key: "thread:group:x".into(),
            sequence: 1,
            event_type: "group_message".into(),
            actor_kind: "human".into(),
            actor_id: "human".into(),
            payload_version: 1,
            payload: serde_json::json!({
                "body": "hi",
                "mentions": ["b"],
                "from_kind": "human",
                "from_id": "human",
                "in_reply_to": "p0",
            }),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k".into(),
            created_at: T0.into(),
        };
        let members = vec![
            ("a".to_string(), "Reviews Rust PRs.".to_string()),
            ("b".to_string(), String::new()),
        ];
        let expected = group_message_envelope(
            &event,
            "build",
            GroupWakeKind::Asked,
            &[],
            &members,
            &[],
            None,
        );
        for field in [
            "thread_id=\"group:x\"",
            "title=\"build\"",
            "<members>a: Reviews Rust PRs.; b</members>",
            "from=\"human:human\"",
            "mentions=\"b\"",
            "in_reply_to=\"p0\"",
            "reply_expected=\"true\"",
            "waiting on the group",
            "<body>hi</body>",
        ] {
            assert!(expected.contains(field), "missing {field} in {expected}");
        }
        let deferred = group_message_envelope(
            &event,
            "build",
            GroupWakeKind::Optional,
            &[],
            &[],
            &[],
            None,
        );
        assert!(!deferred.contains("members:"));
        assert!(deferred.contains("a member posted this to the group"));
        assert!(deferred.contains("reply_expected=\"false\""));
        assert!(!deferred.contains("lead:"));
        let led = group_message_envelope(
            &event,
            "build",
            GroupWakeKind::Asked,
            &[],
            &[],
            &[],
            Some(("b", true)),
        );
        assert!(led.contains("<lead agent=\"you\">You lead this round"));
        let other = group_message_envelope(
            &event,
            "build",
            GroupWakeKind::Optional,
            &[],
            &[],
            &[],
            Some(("b", false)),
        );
        assert!(other.contains("<lead agent=\"b\">owns this round's follow-ups"));
    }

    /// The wake carries the thread's recent history like a DM wake does, with
    /// `body` still last so nothing runs into the sender's text.
    #[test]
    fn envelope_renders_the_history_digest_and_keeps_body_last() {
        let event = crate::coordination::types::CoordinationEvent {
            event_id: "e3".into(),
            thread_id: "group:x".into(),
            partition_key: "thread:group:x".into(),
            sequence: 3,
            event_type: "group_message".into(),
            actor_kind: "human".into(),
            actor_id: "human".into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "wake body"}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k".into(),
            created_at: T2.into(),
        };
        let prior = |sequence: u64, actor_kind: &str, actor_id: &str, body: &str, auto: bool| {
            let mut payload = serde_json::json!({"body": body});
            if auto {
                payload["auto"] = serde_json::json!(true);
            }
            crate::coordination::types::CoordinationEvent {
                event_id: format!("e{sequence}"),
                thread_id: "group:x".into(),
                partition_key: "thread:group:x".into(),
                sequence,
                event_type: "group_message".into(),
                actor_kind: actor_kind.into(),
                actor_id: actor_id.into(),
                payload_version: 1,
                payload,
                causation_id: None,
                correlation_id: None,
                idempotency_key: format!("k{sequence}"),
                created_at: T0.into(),
            }
        };
        let history = vec![
            prior(1, "agent", "a", "first post", false),
            prior(2, "human", "human", "second post", false),
            prior(3, "agent", "a", "auto ack", true),
        ];
        // The digest hides the `auto` event, so two messages render.
        let env = group_message_envelope(
            &event,
            "build",
            GroupWakeKind::Asked,
            &history,
            &[],
            &[],
            None,
        );
        assert!(env.contains("<history messages=\"2\" order=\"oldest first\">"));
        assert!(env.contains("1 agent:a: first post"));
        assert!(env.contains("2 human:human: second post"));
        assert!(!env.contains("auto ack"));
        assert!(env.contains("Recent history only; use read.thread for more."));
        let digest_at = env.find("<history").expect("digest present");
        let body_at = env.find("<body>wake body</body>").expect("body present");
        assert!(digest_at < body_at, "body must stay last: {env}");
        assert!(env.ends_with("</group_message>"));

        let env =
            group_message_envelope(&event, "build", GroupWakeKind::Asked, &[], &[], &[], None);
        assert!(env.contains("<history>(first message in this conversation)</history>"));
        assert!(env.find("<history").unwrap() < env.find("<body>wake body</body>").unwrap());
    }

    #[test]
    fn events_before_returns_prior_non_auto_events_even_after_many_newer_posts() {
        let (db, id) = group();
        let p1 = db
            .post_group_message(&id, ("human", "human"), "first", &[], None, "k1", T0)
            .unwrap();
        let p2 = db
            .post_group_message(&id, ("agent", "a"), "second", &[], None, "k2", T1)
            .unwrap();
        db.append_event(&crate::coordination::types::CoordinationEvent {
            event_id: "auto-1".into(),
            thread_id: id.clone(),
            partition_key: format!("thread:{id}"),
            sequence: 0,
            event_type: "group_message".into(),
            actor_kind: "agent".into(),
            actor_id: "a".into(),
            payload_version: 1,
            payload: serde_json::json!({"body": "ack", "auto": true}),
            causation_id: None,
            correlation_id: None,
            idempotency_key: "k-auto".into(),
            created_at: T1.into(),
        })
        .unwrap();
        let target = db
            .post_group_message(
                &id,
                ("human", "human"),
                "wake post",
                &["b".into()],
                None,
                "k3",
                T2,
            )
            .unwrap();
        for i in 0..15 {
            db.post_group_message(
                &id,
                ("agent", "c"),
                &format!("later-{i}"),
                &[],
                None,
                &format!("kl-{i}"),
                T2,
            )
            .unwrap();
        }
        let history = db
            .events_before(
                &id,
                target.sequence,
                super::super::direct::DIRECT_HISTORY_ON_WAKE,
            )
            .unwrap();
        let seqs: Vec<u64> = history.iter().map(|e| e.sequence).collect();
        assert_eq!(seqs, vec![p1.sequence, p2.sequence]);
    }
}
