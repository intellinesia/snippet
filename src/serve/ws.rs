use super::api_error;
use super::*;

// A shell belongs to the machine: switching or closing a session must not kill
// it. `/attach` cannot serve this because it calls `ensure_live`, so a socket
// with no live session gets a 404. This route carries the same `wire: term`
// frames over a socket that requires no session.
//
// Lifecycle is still explicit: the client creates and closes shells through the
// same `open`/`new`/`close` ops, so a dropped socket never destroys a pty.
pub(crate) async fn shells_ws(ws: WebSocketUpgrade, State(d): State<Shared>) -> Response {
    let terms = d.shells.clone();
    ws.on_upgrade(move |socket| handle_shells_ws(socket, terms))
}

async fn handle_shells_ws(socket: WebSocket, terms: Arc<crate::term::SessionTerms>) {
    use base64::Engine;
    let (mut sender, mut receiver) = socket.split();
    let term_client = terms.subscribe();
    let push_terms = terms.clone();
    let mut term_seq: u64 = 0;

    // Reconnect support: report what already exists, so a client that
    // reattaches rebuilds its strip instead of showing nothing while the ptys
    // keep running.
    let hello = term_inventory_frame(&terms).to_string();
    if sender.send(Message::Text(hello.into())).await.is_err() {
        return;
    }

    let push = tokio::spawn(async move {
        let mut term_changes = push_terms.changes();
        'push: loop {
            term_changes.borrow_and_update();
            for (id, chunk, cols, rows, alive) in push_terms.poll_client(&term_client) {
                if chunk.is_empty() && alive {
                    continue;
                }
                term_seq = term_seq.wrapping_add(1);
                let frame = serde_json::json!({
                    "wire": "term",
                    "op": "out",
                    "id": id,
                    "seq": term_seq,
                    "data": base64::engine::general_purpose::STANDARD.encode(&chunk),
                    "cols": cols,
                    "rows": rows,
                    "alive": alive,
                });
                if let Ok(json) = serde_json::to_string(&frame)
                    && sender.send(Message::Text(json.into())).await.is_err()
                {
                    break 'push;
                }
            }
            let _ = tokio::time::timeout(PUSH_FALLBACK_TICK, term_changes.changed()).await;
        }
    });

    while let Some(Ok(msg)) = receiver.next().await {
        match msg {
            Message::Text(t) => {
                if let Ok(val) = serde_json::from_str::<serde_json::Value>(t.as_str())
                    && val.get("wire").and_then(|w| w.as_str()) == Some("term")
                {
                    apply_term_client(&terms, &val);
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    push.abort();
}

// WS /attach?session= — stream this session's HarnessState + receive LoopInput.
pub(crate) async fn attach_ws(
    ws: WebSocketUpgrade,
    State(d): State<Shared>,
    Query(q): Query<AttachQuery>,
) -> Response {
    let on = |v: &Option<String>| v.as_deref().is_some_and(|v| v != "0" && v != "false");
    let stream_delta = on(&q.stream_delta);
    let term_inventory = on(&q.term_inventory);
    let wire_mode = match q.enc.as_deref() {
        Some("zstream") => WireMode::Stream,
        Some("gzip") => WireMode::Gzip,
        _ => WireMode::Plain,
    };
    let resume = q.from.zip(q.at).filter(|(from, _)| *from > 0);
    if crate::session::is_lane_session_id(&q.session) {
        let Some(state_path) = state_path_for_id(&q.session)
            .filter(|path| crate::session::read_session_meta(path).is_some())
        else {
            return api_error(StatusCode::NOT_FOUND, "no such lane");
        };
        let stream: crate::llm::StreamHandle =
            std::sync::Arc::new(std::sync::Mutex::new(crate::llm::StreamBuffer::default()));
        let daemon = d.clone();
        let session = q.session.clone();
        return ws.on_upgrade(move |socket| {
            handle_ws(
                socket,
                daemon,
                session,
                state_path,
                stream,
                None,
                AttachOptions {
                    stream_delta,
                    read_only: true,
                    wire_mode,
                    resume,
                    term_inventory: false,
                },
            )
        });
    }
    match d.ensure_live(&q.session).await {
        Some((_, state_path, stream)) => {
            let terms = {
                let sessions = d.sessions.lock().await;
                sessions.get(&q.session).map(|s| s.terms.clone())
            };
            let daemon = d.clone();
            let session = q.session.clone();
            ws.on_upgrade(move |socket| {
                handle_ws(
                    socket,
                    daemon,
                    session,
                    state_path,
                    stream,
                    terms,
                    AttachOptions {
                        stream_delta,
                        read_only: false,
                        wire_mode,
                        resume,
                        term_inventory,
                    },
                )
            })
        }
        None => api_error(StatusCode::NOT_FOUND, "no such session"),
    }
}

#[derive(Clone, Copy)]
struct AttachOptions {
    stream_delta: bool,
    read_only: bool,
    wire_mode: WireMode,
    resume: Option<(usize, i64)>,
    term_inventory: bool,
}

async fn handle_ws(
    socket: WebSocket,
    daemon: Shared,
    session: String,
    state_path: PathBuf,
    stream: crate::llm::StreamHandle,
    terms: Option<std::sync::Arc<crate::term::SessionTerms>>,
    options: AttachOptions,
) {
    let AttachOptions {
        stream_delta,
        read_only,
        wire_mode,
        resume: resume_request,
        term_inventory,
    } = options;
    let (mut sender, mut receiver) = socket.split();
    let (history_tx, history_rx) = tokio::sync::mpsc::unbounded_channel::<(usize, Option<usize>)>();
    let history_request_tx = history_tx.clone();
    let (ping_tx, mut ping_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let (refused_tx, mut refused_rx) = tokio::sync::mpsc::unbounded_channel::<serde_json::Value>();

    let push_daemon = daemon.clone();
    let push_session = session.clone();
    let push_state_path = state_path.clone();
    let push_stream = stream.clone();
    let push_terms = terms.clone();
    // Taken before client input is read, so a shell this socket is opening is not listed as dead.
    let term_client = terms.as_ref().map(|t| t.subscribe());
    // Opt-in: app builds that predate it read a frame without an id as terminal "0".
    let inventory = terms.as_ref().filter(|_| term_inventory).map(|t| {
        t.pump();
        term_inventory_frame(t)
    });
    let push = tokio::spawn(async move {
        let daemon = push_daemon;
        let session = push_session;
        let state_path = push_state_path;
        let stream = push_stream;
        let terms = push_terms;
        let mut history_rx = history_rx;
        let mut signals = AttachSignals {
            session: crate::conversations::session_changes(),
            stream: crate::llm::StreamBuffer::changes(&stream),
            term: terms.as_ref().map(|t| t.changes()),
            session_woke: false,
        };
        let mut check_state_next = true;
        let mut pending_history: Option<(usize, Option<usize>)> = None;
        let mut pinged = false;
        let mut last_state_fingerprint = None;
        let mut last_events: Vec<crate::harness::HarnessEvent> = Vec::new();
        let mut last_event_offset = 0usize;
        let mut last_lanes_json: Option<String> = None;
        let mut last_lane_map: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        let mut last_stream_fp: u64 = 0;
        let mut sent_text = String::new();
        let mut sent_thinking = String::new();
        let mut sent_once = false;
        let mut last_queue_revision = 0;
        let mut attach_revision: u64 = 0;
        let mut term_seq: u64 = 0;
        let mut last_counts: Option<SessionCounts> = None;
        let mut last_counts_bg_rev: u64 = 0;
        let mut last_counts_pr_rev: u64 = 0;
        let mut last_counts_check: Option<tokio::time::Instant> = None;
        let mut workspace_dir: Option<PathBuf> = None;
        let mut resume_request = resume_request;
        let mut packer = Packer::new(wire_mode);
        let packed = wire_mode != WireMode::Plain;
        let mut last_frame_sent = tokio::time::Instant::now();
        let load_initial = |path: &Path| {
            let path = path.to_path_buf();
            async move {
                tokio::task::spawn_blocking(move || load_initial_state(&path))
                    .await
                    .ok()
                    .flatten()
                    .map(|(s, off)| (s, false, off))
            }
        };
        if let Some(frame) = inventory
            && !send_wire(&mut sender, frame.to_string(), &mut packer).await
        {
            return;
        }
        'attach: loop {
            let check_state = std::mem::take(&mut check_state_next) | signals.mark_seen();
            let queue_revision = daemon.queue_revision.load(Ordering::Acquire);
            let fingerprint = if check_state {
                let store = daemon.store.clone();
                let path = state_path.clone();
                tokio::task::spawn_blocking(move || session_state_fingerprint(&store, &path))
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            let state_changed = fingerprint.is_some_and(|fp| Some(fp) != last_state_fingerprint)
                || queue_revision != last_queue_revision;
            let bg_rev = crate::bg::revision();
            let pr_rev = super::github_routes::pr_cache_revision();
            let mut precomputed_counts: Option<SessionCounts> = None;
            let mut counts_changed = false;
            if check_state
                && !state_changed
                && let Some(ws) = workspace_dir.as_ref()
                && (last_counts.is_none()
                    || bg_rev != last_counts_bg_rev
                    || pr_rev != last_counts_pr_rev
                    || last_counts_check.is_none_or(|t| t.elapsed() >= COUNTS_TTL_CHECK))
            {
                let store = daemon.store.clone();
                let sid = session.clone();
                let ws = ws.clone();
                if let Ok(counts) =
                    tokio::task::spawn_blocking(move || compute_session_counts(&store, &sid, &ws))
                        .await
                {
                    last_counts_bg_rev = bg_rev;
                    last_counts_pr_rev = pr_rev;
                    last_counts_check = Some(tokio::time::Instant::now());
                    counts_changed = Some(counts) != last_counts;
                    precomputed_counts = Some(counts);
                }
            }
            if let Some(fingerprint) = fingerprint
                && (state_changed || counts_changed)
            {
                let resume = !last_events.is_empty();
                let resumed = match resume_request.take() {
                    Some((from, at)) => resume_tail(&state_path, from, at).await,
                    None => None,
                };
                let was_resumed = resumed.is_some();
                let loaded = if let Some((state, base, from)) = resumed {
                    last_events = state.events[..from - base].to_vec();
                    last_event_offset = base;
                    Some((state, true, base))
                } else if resume {
                    let path = state_path.clone();
                    let from = last_event_offset;
                    let tail =
                        tokio::task::spawn_blocking(move || read_session_state_tail(&path, from))
                            .await
                            .ok()
                            .flatten();
                    match tail {
                        Some((state, _))
                            if state.events.len() >= last_events.len()
                                && state.events[..last_events.len()] == last_events[..] =>
                        {
                            Some((state, true, last_event_offset))
                        }
                        Some(_) => load_initial(&state_path).await,
                        None => None,
                    }
                } else {
                    load_initial(&state_path).await
                };
                if let Some((mut state, continuous, base_offset)) = loaded {
                    state.hide_scheduled_wake_queue_entries();
                    let hidden = {
                        let mut overlays = daemon.queue_hidden.lock().unwrap();
                        let entries = overlays.entry(session.clone()).or_default();
                        entries.retain(|id| state.queued_inputs.iter().any(|item| &item.id == id));
                        entries.clone()
                    };
                    if !hidden.is_empty() {
                        state
                            .queued_inputs
                            .retain(|item| !hidden.contains(&item.id));
                    }
                    workspace_dir =
                        (!state.workspace.is_empty()).then(|| PathBuf::from(&state.workspace));
                    let counts = match precomputed_counts {
                        Some(c) => c,
                        None => {
                            let store = daemon.store.clone();
                            let sid = session.clone();
                            let ws = workspace_dir.clone();
                            let computed = tokio::task::spawn_blocking(move || match ws {
                                Some(ref dir) if dir.is_dir() => {
                                    compute_session_counts(&store, &sid, dir)
                                }
                                _ => SessionCounts::default(),
                            })
                            .await
                            .unwrap_or_default();
                            last_counts_bg_rev = crate::bg::revision();
                            last_counts_pr_rev = super::github_routes::pr_cache_revision();
                            last_counts_check = Some(tokio::time::Instant::now());
                            computed
                        }
                    };
                    last_counts = Some(counts);
                    let events = std::mem::take(&mut state.events);
                    let mut backfill: Option<serde_json::Value> = None;
                    if let Ok(mut v) = serde_json::to_value(&state) {
                        if let Some(o) = v.as_object_mut() {
                            o.remove("messages");
                            if let Some(queued) = o.get_mut("queued_inputs") {
                                show_items(&daemon, &session, queued);
                            }
                            // Rate limits are PROVIDER-scoped. Only ChatGPT sessions get
                            // the account-wide overlay; every other provider gets NO
                            // rate_limit — including scrubbing a stale snapshot persisted
                            // before a model switch (it showed ChatGPT's monthly limits
                            // on an anthropic-compatible chat).
                            if daemon.session_provider(&session).await == "chatgpt" {
                                if let Some(g) = crate::chatgpt::read_global_usage()
                                    && let Ok(gv) = serde_json::to_value(&g)
                                {
                                    o.insert("rate_limit".into(), gv);
                                }
                            } else {
                                o.remove("rate_limit");
                            }
                        }
                        if let Some(lanes) = v.get_mut("lanes").and_then(|l| l.as_array_mut()) {
                            for (lane_json, record) in lanes.iter_mut().zip(state.lanes.iter()) {
                                crate::lanes::attach_recent(lane_json, record);
                            }
                        }
                        let lane_map: std::collections::HashMap<String, String> = v
                            .get("lanes")
                            .and_then(|l| l.as_array())
                            .map(|lanes| {
                                lanes
                                    .iter()
                                    .filter_map(|lane| {
                                        let id = lane.get("id")?.as_str()?.to_string();
                                        Some((id, lane.to_string()))
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        let lanes_json = v
                            .get("lanes")
                            .map(|l| l.to_string())
                            .unwrap_or_else(|| "[]".to_string());
                        attach_revision = attach_revision.wrapping_add(1);
                        if let Some(o) = v.as_object_mut() {
                            o.insert("revision".into(), serde_json::json!(attach_revision));
                            o.insert("counts".into(), serde_json::json!(counts));
                            if continuous {
                                let total_events = last_event_offset + events.len();
                                o.insert("wire".into(), serde_json::json!("delta"));
                                let mut added = wire_events_slice(&events, last_events.len());
                                show_items(&daemon, &session, &mut added);
                                stamp_event_times(
                                    &state_path,
                                    last_event_offset + last_events.len(),
                                    &mut added,
                                )
                                .await;
                                o.insert("new_events".into(), added);
                                o.insert("event_count".into(), serde_json::json!(events.len()));
                                o.insert("total_events".into(), serde_json::json!(total_events));
                                if was_resumed {
                                    o.insert("resumed".into(), serde_json::json!(true));
                                }
                                if last_lanes_json.as_deref() == Some(lanes_json.as_str()) {
                                    o.remove("lanes");
                                } else if packed
                                    && !last_lane_map.is_empty()
                                    && let Some(serde_json::Value::Array(lanes)) = o.remove("lanes")
                                {
                                    let ids: Vec<serde_json::Value> = lanes
                                        .iter()
                                        .map(|lane| lane.get("id").cloned().unwrap_or_default())
                                        .collect();
                                    let patch: Vec<serde_json::Value> = lanes
                                        .into_iter()
                                        .filter(|lane| {
                                            let id = lane.get("id").and_then(|i| i.as_str());
                                            id.and_then(|id| last_lane_map.get(id))
                                                != Some(&lane.to_string())
                                        })
                                        .collect();
                                    o.insert("lanes_patch".into(), serde_json::json!(patch));
                                    o.insert("lane_ids".into(), serde_json::json!(ids));
                                } else if !o.contains_key("lanes") {
                                    o.insert("lanes".into(), serde_json::json!([]));
                                }
                                last_events = events;
                            } else {
                                let (rel_start, _, _) = session_event_page(&events, None, None);
                                let start = base_offset + rel_start;
                                last_event_offset = start;
                                o.insert("wire".into(), serde_json::json!("snapshot"));
                                let mut window = wire_events_slice(&events, rel_start);
                                show_items(&daemon, &session, &mut window);
                                stamp_event_times(&state_path, start, &mut window).await;
                                let older = if packed {
                                    split_first_paint(&mut window)
                                } else {
                                    Vec::new()
                                };
                                let shown_start = start + older.len();
                                if !older.is_empty() {
                                    backfill = Some(serde_json::json!({
                                        "wire": "history",
                                        "events": older,
                                        "start": start,
                                        "end": shown_start,
                                        "has_older": start > 0,
                                    }));
                                }
                                o.insert("events".into(), window);
                                o.insert("event_offset".into(), serde_json::json!(shown_start));
                                last_events = events[rel_start..].to_vec();
                            }
                        }
                        last_lanes_json = Some(lanes_json);
                        last_lane_map = lane_map;
                        last_queue_revision = queue_revision;
                        if let Ok(json) = serde_json::to_string(&v) {
                            if !send_wire(&mut sender, json, &mut packer).await {
                                break;
                            }
                            if let Some(frame) = backfill.take()
                                && !send_wire(&mut sender, frame.to_string(), &mut packer).await
                            {
                                break;
                            }
                            last_frame_sent = tokio::time::Instant::now();
                            last_state_fingerprint = Some(fingerprint);
                        }
                    }
                }
            }
            {
                use std::hash::{Hash, Hasher};
                let snap = crate::llm::StreamBuffer::snapshot(&stream);
                let think = crate::llm::StreamBuffer::snapshot_thinking(&stream);
                let (visible, voice) = stream
                    .try_lock()
                    .map(|b| (b.text_visible, b.voice_turn))
                    .unwrap_or((false, false));
                let mut h = std::collections::hash_map::DefaultHasher::new();
                snap.hash(&mut h);
                think.hash(&mut h);
                visible.hash(&mut h);
                let fp = h.finish();
                if fp != last_stream_fp {
                    last_stream_fp = fp;
                    let append = stream_delta
                        && sent_once
                        && snap.starts_with(&sent_text)
                        && think.starts_with(&sent_thinking);
                    let frame = if append {
                        stream_frame(
                            true,
                            &snap[sent_text.len()..],
                            &think[sent_thinking.len()..],
                            visible,
                            voice,
                        )
                    } else {
                        stream_frame(false, &snap, &think, visible, voice)
                    };
                    sent_once = true;
                    sent_text = snap;
                    sent_thinking = think;
                    if let Ok(json) = serde_json::to_string(&frame)
                        && !send_wire(&mut sender, json, &mut packer).await
                    {
                        break;
                    }
                }
            }
            if let Some(terms) = terms.as_ref() {
                use base64::Engine;
                // Incremental PTY bytes only. Replaying raw scrollback into a
                // sized vt100 (tmux/ghostty-style: emulator owns the grid;
                // clients get live bytes or a cell snapshot, never CSI history)
                // is what glued `ls` onto the fish prompt.
                let frames = match term_client.as_ref() {
                    Some(c) => terms.poll_client(c),
                    None => terms.poll_all(),
                };
                for (id, chunk, cols, rows, alive) in frames {
                    if chunk.is_empty() && alive {
                        continue;
                    }
                    term_seq = term_seq.wrapping_add(1);
                    let frame = serde_json::json!({
                        "wire": "term",
                        "op": "out",
                        "id": id,
                        "seq": term_seq,
                        "data": base64::engine::general_purpose::STANDARD.encode(&chunk),
                        "cols": cols,
                        "rows": rows,
                        "alive": alive,
                    });
                    if let Ok(json) = serde_json::to_string(&frame)
                        && !send_wire(&mut sender, json, &mut packer).await
                    {
                        break 'attach;
                    }
                }
            }
            if let Some((before, limit)) = pending_history
                .take()
                .or_else(|| history_rx.try_recv().ok())
            {
                let paged = match limit {
                    Some(size) => {
                        let path = state_path.clone();
                        tokio::task::spawn_blocking(move || {
                            crate::session::read_session_event_page(
                                &path,
                                Some(before),
                                size.clamp(1, 500),
                            )
                        })
                        .await
                        .ok()
                        .flatten()
                    }
                    None => None,
                };
                let paged = match paged {
                    Some(paged) => Some(paged),
                    None => {
                        let path = state_path.clone();
                        tokio::task::spawn_blocking(move || {
                            let (state, _) = read_session_state_tail(&path, 0)?;
                            let (start, end, _) =
                                session_event_page(&state.events, Some(before), limit);
                            Some((state.events[start..end].to_vec(), start, end))
                        })
                        .await
                        .ok()
                        .flatten()
                    }
                };
                if let Some((events, start, end)) = paged {
                    let has_older = start > 0;
                    let mut page = wire_events(&events);
                    show_items(&daemon, &session, &mut page);
                    stamp_event_times(&state_path, start, &mut page).await;
                    let frame = serde_json::json!({
                        "wire": "history",
                        "events": page,
                        "start": start,
                        "end": end,
                        "has_older": has_older,
                    });
                    if !send_wire(&mut sender, frame.to_string(), &mut packer).await {
                        break;
                    }
                    last_frame_sent = tokio::time::Instant::now();
                }
            }
            while ping_rx.try_recv().is_ok() {
                pinged = true;
            }
            if std::mem::take(&mut pinged) || last_frame_sent.elapsed() >= HEARTBEAT {
                if sender
                    .send(Message::Text("{\"wire\":\"hb\"}".into()))
                    .await
                    .is_err()
                {
                    break;
                }
                last_frame_sent = tokio::time::Instant::now();
            }
            let deadline =
                (last_frame_sent + HEARTBEAT).min(tokio::time::Instant::now() + PUSH_FALLBACK_TICK);
            tokio::select! {
                _ = signals.changed() => {}
                Some(request) = history_rx.recv() => pending_history = Some(request),
                Some(()) = ping_rx.recv() => pinged = true,
                Some(frame) = refused_rx.recv() => {
                    if !send_wire(&mut sender, frame.to_string(), &mut packer).await {
                        break;
                    }
                    last_frame_sent = tokio::time::Instant::now();
                }
                _ = tokio::time::sleep_until(deadline) => check_state_next = true,
            }
        }
    });

    // Each idempotent client input may carry a nonce. On reconnect the mobile
    // client resends with the same nonce so the server drops duplicates.
    while let Some(Ok(msg)) = receiver.next().await {
        match msg {
            Message::Text(t) => {
                let Ok(val) = serde_json::from_str::<serde_json::Value>(t.as_str()) else {
                    continue;
                };
                if val["kind"] == "ping" {
                    let _ = ping_tx.send(());
                    continue;
                }
                if val["wire"] == "term" {
                    if let Some(terms) = terms.as_ref() {
                        apply_term_client(terms, &val);
                    }
                    continue;
                }
                if val["kind"] == "history" {
                    let before = val["before"].as_u64().unwrap_or(0) as usize;
                    let limit = val["limit"].as_u64().map(|limit| limit as usize);
                    let _ = history_request_tx.send((before, limit));
                    continue;
                }
                let admitted = admit(&daemon, &session, &val, read_only)
                    .await
                    .unwrap_or_else(|refusal| {
                        let _ = refused_tx.send(refused_frame(&val, &refusal));
                        None
                    });
                let parsed_val = Some(val);
                if let Some(Admitted {
                    input,
                    items,
                    receipt,
                    claimed,
                }) = admitted
                {
                    let typed_text = match input.inner() {
                        LoopInput::UserMessage(text) | LoopInput::Answer(text) => {
                            Some(text.clone())
                        }
                        _ => None,
                    };
                    let mut input = match &items {
                        Some((_, text)) => with_text(input, text),
                        None => with_attachments(input, parsed_val.as_ref()),
                    };
                    // Attribution is the daemon's to give, never the client's to claim.
                    if let LoopInput::Queue(item) = &mut input {
                        item.source = None;
                    }
                    let via = parsed_val
                        .as_ref()
                        .and_then(|v| v.get("via"))
                        .and_then(|v| v.as_str())
                        .filter(|v| {
                            matches!(
                                *v,
                                "app" | "notification" | "desk" | "tui" | "voice" | "agent"
                            )
                        })
                        .unwrap_or("app");
                    let by = parsed_val
                        .as_ref()
                        .and_then(|v| v.get("by"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("human");
                    if matches!(
                        input.inner(),
                        LoopInput::UserMessage(_)
                            | LoopInput::Answer(_)
                            | LoopInput::Queue(_)
                            | LoopInput::SteerQueued(_)
                            | LoopInput::Approve
                            | LoopInput::ApproveAll
                            | LoopInput::ApproveRule
                            | LoopInput::Deny
                    ) {
                        let _ = daemon
                            .store
                            .set_session_user_seen(&session, crate::session::now_unix_secs());
                    }
                    // When the user steps in and drives an agent-managed work
                    // session directly, ownership transfers to the user.
                    if by == "human"
                        && matches!(
                            input.inner(),
                            LoopInput::UserMessage(_)
                                | LoopInput::Queue(_)
                                | LoopInput::SteerQueued(_)
                        )
                        && !crate::session::is_inbox_session_id(&session)
                        && session != crate::lead::SESSION_ID
                        && daemon
                            .store
                            .session_managed_by(&session)
                            .ok()
                            .flatten()
                            .as_deref()
                            == Some("agent")
                    {
                        let prev_desk =
                            crate::coordination::origin::managing_desk(&daemon.store, &session);
                        let _ = daemon.store.set_session_managed_by(&session, "human");
                        crate::members::park_seats_in(
                            &daemon.store,
                            &session,
                            &chrono::Utc::now().to_rfc3339(),
                        );
                        if let Some(desk) = prev_desk {
                            let label =
                                crate::coordination::origin::session_label(&daemon.store, &session);
                            let now = chrono::Utc::now().to_rfc3339();
                            let _ = daemon.store.enqueue_desk_event(
                                &crate::coordination::desk_inbox::NewDeskEvent {
                                    agent_id: desk,
                                    kind: "session".into(),
                                    thread_id: None,
                                    reply_thread: None,
                                    source_ref: Some(format!(
                                        "takeover:{session}:{}",
                                        crate::session::now_unix_secs()
                                    )),
                                    priority: 10,
                                    is_mention: false,
                                    summary: format!(
                                        "The user took over session {label} ({session}); hands off unless asked."
                                    ),
                                    payload: Some(serde_json::json!({
                                        "session": session,
                                        "event": "user_takeover",
                                    })),
                                    deadline_at: None,
                                    wake: false,
                                },
                                &now,
                            );
                        }
                    }
                    let answered = match input.inner() {
                        LoopInput::Answer(text) => {
                            direct::latest_question_event(&daemon.store, &session)
                                .map(|question| (question.event_id, text.clone()))
                        }
                        _ => None,
                    };
                    if matches!(
                        input.inner(),
                        LoopInput::UserMessage(_)
                            | LoopInput::Queue(_)
                            | LoopInput::Answer(_)
                            | LoopInput::SteerQueued(_)
                            | LoopInput::Interrupt
                    ) {
                        crate::speech::cancel_all("interrupted");
                    }
                    if matches!(input.inner(), LoopInput::UserMessage(_))
                        && resume_lean(&session, true)
                    {
                        daemon
                            .deliver_or_log(&session, LoopInput::ContinueLean)
                            .await;
                    }
                    let input = if let Some(original) =
                        typed_text.filter(|_| by == "human" && via != "agent")
                    {
                        input.with_human_direction(via, original)
                    } else {
                        match input {
                            LoopInput::Approve
                            | LoopInput::ApproveAll
                            | LoopInput::ApproveRule
                            | LoopInput::Deny => input
                                .with_source(by, via)
                                .with_request_id(named_request(parsed_val.as_ref())),
                            LoopInput::Answer(_)
                            | LoopInput::UserMessage(_)
                            | LoopInput::Interrupt => input.with_source(by, via),
                            other => other,
                        }
                    };
                    let input = match receipt {
                        Some(receipt) => input.with_receipt(receipt),
                        None => input,
                    };
                    if let Err(error) = daemon.deliver(&session, input).await {
                        let field = |key| parsed_val.as_ref().and_then(|v| v.get(key));
                        if let Some(nonce) = claimed {
                            daemon.release_request(&session, &nonce);
                        }
                        if let Some((id, _)) = &items {
                            crate::items::forget_message(&daemon.store, id);
                        }
                        let _ = refused_tx.send(serde_json::json!({
                            "wire": "refused",
                            "input": field("kind"),
                            "nonce": field("nonce"),
                            "error": error,
                        }));
                    } else if let Some((question, text)) = answered {
                        let _ = direct::record_question_answer(
                            &daemon.store,
                            &session,
                            &question,
                            &text,
                            None,
                        );
                    }
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
    push.abort();
}

const HEARTBEAT: Duration = Duration::from_secs(5);
const RESUME_CONTEXT_EVENTS: usize = 64;
const PACK_MIN_BYTES: usize = 1024;
const PACK_CHUNK_BYTES: usize = 16 * 1024;
const PACK_BLOCKING_BYTES: usize = 256 * 1024;
const PACK_FLAG_BASE: u8 = 0x80;
const PACK_FLAG_FINAL: u8 = 0x01;
const PACK_FLAG_GZIP: u8 = 0x02;
const PACK_FLAG_STREAM: u8 = 0x04;
const FIRST_PAINT_BYTES: usize = 32 * 1024;
const FIRST_PAINT_MIN_EVENTS: usize = 12;

#[derive(Clone, Copy, PartialEq, Eq)]
enum WireMode {
    Plain,
    Gzip,
    Stream,
}

struct Packer {
    mode: WireMode,
    stream: Option<Box<flate2::Compress>>,
}

impl Packer {
    fn new(mode: WireMode) -> Self {
        let stream = (mode == WireMode::Stream)
            .then(|| Box::new(flate2::Compress::new(flate2::Compression::new(6), false)));
        Self { mode, stream }
    }
}

fn deflate_sync(z: &mut flate2::Compress, input: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() / 3 + 256);
    let mut consumed = 0usize;
    loop {
        if out.capacity() - out.len() < 1024 {
            out.reserve(out.capacity().max(4096));
        }
        let before = z.total_in();
        z.compress_vec(&input[consumed..], &mut out, flate2::FlushCompress::Sync)
            .ok()?;
        consumed += (z.total_in() - before) as usize;
        if consumed >= input.len() && out.len() < out.capacity() {
            return Some(out);
        }
    }
}

fn split_first_paint(window: &mut serde_json::Value) -> Vec<serde_json::Value> {
    let Some(list) = window.as_array_mut() else {
        return Vec::new();
    };
    let mut bytes = 0usize;
    let mut keep = 0usize;
    for event in list.iter().rev() {
        let size = event.to_string().len();
        if keep >= FIRST_PAINT_MIN_EVENTS && bytes + size > FIRST_PAINT_BYTES {
            break;
        }
        bytes += size;
        keep += 1;
    }
    let split = list.len() - keep;
    list.drain(..split).collect()
}

fn gzip_bytes(raw: &[u8]) -> Option<Vec<u8>> {
    use std::io::Write;
    let mut enc = flate2::write::GzEncoder::new(
        Vec::with_capacity(raw.len() / 4),
        flate2::Compression::new(5),
    );
    enc.write_all(raw).ok()?;
    enc.finish().ok()
}

async fn send_wire<S>(sender: &mut S, json: String, packer: &mut Packer) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
{
    if packer.mode == WireMode::Stream {
        let Some(mut z) = packer.stream.take() else {
            return false;
        };
        let out = if json.len() >= PACK_BLOCKING_BYTES {
            match tokio::task::spawn_blocking(move || {
                let out = deflate_sync(&mut z, json.as_bytes());
                (z, out)
            })
            .await
            {
                Ok((z, out)) => {
                    packer.stream = Some(z);
                    out
                }
                Err(_) => return false,
            }
        } else {
            let out = deflate_sync(&mut z, json.as_bytes());
            packer.stream = Some(z);
            out
        };
        let Some(out) = out else {
            return false;
        };
        for message in pack_messages(&out, PACK_FLAG_STREAM) {
            if sender.send(Message::Binary(message.into())).await.is_err() {
                return false;
            }
        }
        return true;
    }
    if packer.mode == WireMode::Plain || json.len() < PACK_MIN_BYTES {
        return sender.send(Message::Text(json.into())).await.is_ok();
    }
    let gz = if json.len() >= PACK_BLOCKING_BYTES {
        let raw = json.clone();
        tokio::task::spawn_blocking(move || gzip_bytes(raw.as_bytes()))
            .await
            .ok()
            .flatten()
    } else {
        gzip_bytes(json.as_bytes())
    };
    let Some(gz) = gz else {
        return sender.send(Message::Text(json.into())).await.is_ok();
    };
    drop(json);
    for message in pack_messages(&gz, PACK_FLAG_GZIP) {
        if sender.send(Message::Binary(message.into())).await.is_err() {
            return false;
        }
    }
    true
}

fn pack_messages(gz: &[u8], kind: u8) -> Vec<Vec<u8>> {
    let count = gz.len().div_ceil(PACK_CHUNK_BYTES).max(1);
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let chunk =
            &gz[(i * PACK_CHUNK_BYTES).min(gz.len())..((i + 1) * PACK_CHUNK_BYTES).min(gz.len())];
        let mut flag = PACK_FLAG_BASE | kind;
        if i + 1 == count {
            flag |= PACK_FLAG_FINAL;
        }
        let mut message = Vec::with_capacity(chunk.len() + 1);
        message.push(flag);
        message.extend_from_slice(chunk);
        out.push(message);
    }
    out
}

async fn resume_tail(
    path: &Path,
    from: usize,
    at: i64,
) -> Option<(crate::harness::HarnessState, usize, usize)> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let held = crate::session::read_event_times(&path, from - 1, 1)?;
        if held.first().copied().flatten() != Some(at) {
            return None;
        }
        let base = from.saturating_sub(RESUME_CONTEXT_EVENTS);
        let (state, count) = read_session_state_tail(&path, base)?;
        (count >= from && base + state.events.len() == count).then_some((state, base, from))
    })
    .await
    .ok()
    .flatten()
}
// Backstop for writers that bypass the change signals (e.g. another process).
const PUSH_FALLBACK_TICK: Duration = Duration::from_secs(1);
const COUNTS_TTL_CHECK: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
struct SessionCounts {
    changed_files: usize,
    open_prs: usize,
    processes: usize,
}

fn compute_session_counts(
    store: &crate::store::Store,
    session: &str,
    workspace: &Path,
) -> SessionCounts {
    let changed_files = store
        .get_session_row(session)
        .ok()
        .flatten()
        .and_then(|row| {
            let is_git = crate::session_stats::git_branch(workspace).is_some();
            let raw = if is_git {
                row.total_changes.or(row.last_changes)
            } else {
                row.last_changes
            };
            raw.as_deref()
                .and_then(|j| serde_json::from_str::<crate::session_stats::Changes>(j).ok())
        })
        .map(|c| c.files as usize)
        .unwrap_or(0);
    let open_prs = super::github_routes::cached_open_pr_count(session, workspace);
    let processes = crate::bg::running_count(workspace);
    SessionCounts {
        changed_files,
        open_prs,
        processes,
    }
}

/// Adds each wire event's persisted write time (`at_ms`, unix ms) so clients
/// can time a turn from its events; `start` is the first event's absolute
/// index. A separate key, because `Decision` and `SessionHandoff` already
/// carry their own `at` in seconds. An approval also gets its `request_id`, the
/// id its alert carries, so a client can say which request it is deciding.
fn show_items(daemon: &Shared, session: &str, entries: &mut serde_json::Value) {
    let entries = entries.as_array_mut().into_iter().flatten();
    crate::items::show_items(&daemon.store, session, entries);
}

async fn stamp_event_times(path: &Path, start: usize, events: &mut serde_json::Value) {
    let Some(list) = events.as_array_mut() else {
        return;
    };
    if list.is_empty() {
        return;
    }
    let (path, len) = (path.to_path_buf(), list.len());
    let stamps =
        tokio::task::spawn_blocking(move || crate::session::read_event_stamps(&path, start, len))
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
    apply_event_stamps(list, start, stamps);
}

fn apply_event_stamps(events: &mut [serde_json::Value], start: usize, stamps: Vec<Option<String>>) {
    for (i, (event, stamp)) in events.iter_mut().zip(stamps).enumerate() {
        let (Some(o), Some(stamp)) = (event.as_object_mut(), stamp) else {
            continue;
        };
        if o.get("kind").and_then(|k| k.as_str()) == Some("approval_request") {
            o.insert(
                "request_id".into(),
                serde_json::json!(format!("{}:{stamp}", start + i)),
            );
        }
        if let Some(at) = crate::conversations::stamp_millis(&stamp) {
            o.insert("at_ms".into(), serde_json::json!(at));
        }
    }
}

/// The request a decision names. Any non-null value counts as naming one, so a
/// malformed id matches nothing instead of deciding whatever is waiting.
fn named_request(frame: Option<&serde_json::Value>) -> Option<String> {
    let id = frame?.get("request_id").filter(|id| !id.is_null())?;
    Some(id.as_str().unwrap_or_default().to_string())
}

fn load_initial_state(path: &Path) -> Option<(crate::harness::HarnessState, usize)> {
    if let Some(mut meta) = crate::session::read_session_meta(path)
        && let Some((events, win_start, _)) =
            crate::session::read_session_event_page(path, None, 200)
    {
        meta.events = events;
        return Some((meta, win_start));
    }
    read_session_state_tail(path, 0).map(|(s, _)| (s, 0))
}

/// What wakes an `/attach` push loop besides client requests and the fallback tick.
struct AttachSignals {
    session: tokio::sync::watch::Receiver<()>,
    stream: Option<tokio::sync::watch::Receiver<()>>,
    term: Option<tokio::sync::watch::Receiver<()>>,
    // `changed()` marks the value seen, so remember a session wake for `mark_seen`.
    session_woke: bool,
}

impl AttachSignals {
    /// Marks every signal seen; true when the session store changed since the last call.
    fn mark_seen(&mut self) -> bool {
        let session =
            std::mem::take(&mut self.session_woke) | self.session.borrow_and_update().has_changed();
        for rx in [self.stream.as_mut(), self.term.as_mut()]
            .into_iter()
            .flatten()
        {
            rx.borrow_and_update();
        }
        session
    }

    async fn changed(&mut self) {
        async fn wait(rx: Option<&mut tokio::sync::watch::Receiver<()>>) {
            if let Some(rx) = rx
                && rx.changed().await.is_ok()
            {
                return;
            }
            std::future::pending().await
        }
        tokio::select! {
            _ = wait(Some(&mut self.session)) => self.session_woke = true,
            _ = wait(self.stream.as_mut()) => {}
            _ = wait(self.term.as_mut()) => {}
        }
    }
}

fn term_inventory_frame(terms: &crate::term::SessionTerms) -> serde_json::Value {
    let shells: Vec<serde_json::Value> = terms
        .list()
        .into_iter()
        .map(|(id, alive)| serde_json::json!({ "id": id, "alive": alive }))
        .collect();
    serde_json::json!({ "wire": "term", "op": "list", "shells": shells })
}

fn apply_term_client(terms: &crate::term::SessionTerms, val: &serde_json::Value) {
    use base64::Engine;
    let op = val.get("op").and_then(|v| v.as_str()).unwrap_or("");
    let cols = val.get("cols").and_then(|v| v.as_u64()).unwrap_or(80) as u16;
    let rows = val.get("rows").and_then(|v| v.as_u64()).unwrap_or(24) as u16;
    let id = val
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or("0")
        .to_string();
    match op {
        "open" | "new" => {
            // Honor the client's pane id. Allocating a different one left the
            // TUI painting an empty pane while output landed on an unseen id.
            let id = if op == "new" && id.is_empty() {
                terms.alloc_id()
            } else {
                id
            };
            if let Some(term) = terms.get_or_create(&id) {
                let _ = term.ensure(cols, rows);
                term.resize(cols, rows);
                // Do not snapshot raw scrollback — replaying it into vt100
                // at the current size scrambles fish/zsh/bash prompts.
            }
        }
        "resize" => {
            if let Some(term) = terms.get_or_create(&id) {
                let _ = term.ensure(cols, rows);
                term.resize(cols, rows);
            }
        }
        "in" => {
            // Typing must spawn the pane if `open`/`new` never landed
            // (blank Ctrl-N tab). Dropping `in` on a missing id is why
            // keys look captured but never paint.
            if let Some(term) = terms.get_or_create(&id) {
                let _ = term.ensure(cols, rows);
                if let Some(data) = val.get("data").and_then(|v| v.as_str())
                    && let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(data)
                {
                    term.write(&bytes);
                }
            }
        }
        "close" => terms.close(&id),
        _ => {}
    }
}

// WS /events — device-wide firehose. Emits a compact event on status changes
// (including running) so the session list can update live, even for chats the
// app isn't painting. Durable notifications are emitted as separate full frames.
pub(crate) async fn events_ws(ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(handle_events_ws)
}

async fn handle_events_ws(socket: WebSocket) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = subscribe_device_events();
    let push = tokio::spawn(async move {
        loop {
            let frame = match rx.recv().await {
                Ok(e) => e.to_string(),
                // A slow client missed frames: tell it to refetch rather than drift.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    r#"{"kind":"resync"}"#.to_string()
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
            };
            if sender.send(Message::Text(frame.into())).await.is_err() {
                return;
            }
        }
    });
    while let Some(Ok(msg)) = receiver.next().await {
        if let Message::Close(_) = msg {
            break;
        }
    }
    push.abort();
}

/// Idle PTYs still need a pump so BEL / OSC fire when nobody is attached.
pub(crate) async fn terminal_pump_loop(daemon: Shared) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        for sess in daemon.sessions.lock().await.values() {
            sess.terms.pump();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn attach_frames(
        terms: &Arc<crate::term::SessionTerms>,
        query: &str,
    ) -> Vec<serde_json::Value> {
        use futures_util::SinkExt;
        use std::io::Read;
        use tokio_tungstenite::tungstenite::Message as WsMessage;
        let daemon = Arc::new(crate::serve::tests::test_daemon());
        let dir = tempfile::tempdir().unwrap();
        let (input_tx, _input_rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.sessions.lock().await.insert(
            "s1".into(),
            LiveSession {
                input_tx,
                join: tokio::spawn(std::future::pending()),
                state_path: dir.path().join("missing.json"),
                profile: None,
                stream: Default::default(),
                parking: Default::default(),
                terms: terms.clone(),
            },
        );
        let app = Router::new()
            .route("/attach", get(attach_ws))
            .with_state(daemon);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let url = format!("ws://{addr}/attach?session=s1{query}");
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        ws.send(WsMessage::Text(r#"{"kind":"ping"}"#.into()))
            .await
            .unwrap();
        let mut frames = Vec::new();
        let mut packed = Vec::new();
        let mut inflate = flate2::Decompress::new(false);
        loop {
            let message = tokio::time::timeout(Duration::from_secs(10), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let json = match message {
                WsMessage::Text(text) => text.as_bytes().to_vec(),
                WsMessage::Binary(chunk) => {
                    packed.extend_from_slice(&chunk[1..]);
                    if chunk[0] & PACK_FLAG_FINAL == 0 {
                        continue;
                    }
                    let packed = std::mem::take(&mut packed);
                    let mut json = Vec::with_capacity(1 << 20);
                    if chunk[0] & PACK_FLAG_STREAM != 0 {
                        inflate
                            .decompress_vec(&packed, &mut json, flate2::FlushDecompress::Sync)
                            .unwrap();
                    } else {
                        flate2::read::GzDecoder::new(&packed[..])
                            .read_to_end(&mut json)
                            .unwrap();
                    }
                    json
                }
                _ => continue,
            };
            let frame: serde_json::Value = serde_json::from_slice(&json).unwrap();
            if frame["wire"] == "hb" {
                break;
            }
            frames.push(frame);
        }
        server.abort();
        frames
    }

    #[tokio::test]
    async fn the_terminal_app_sends_files_as_items_and_repeats_after_a_drop() {
        use crate::tui::{App, Draft, store_file};
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = crate::session::store_for_sessions().unwrap();
        let sessions = daemon.store.clone();
        let daemon = Arc::new(daemon);
        let saved = format!("tui-{}", uuid::Uuid::new_v4());
        let state_path = crate::config::workspaces_root().join(&saved);
        let (input_tx, mut input_rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.sessions.lock().await.insert(
            "s1".into(),
            LiveSession {
                input_tx,
                join: tokio::spawn(std::future::pending()),
                state_path,
                profile: None,
                stream: Default::default(),
                parking: Default::default(),
                terms: crate::term::SessionTerms::new(std::env::temp_dir()),
            },
        );
        let router = Router::new()
            .route("/attach", get(attach_ws))
            .with_state(daemon.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let info = crate::serve::sidecar::DaemonInfo {
            url: String::new(),
            token: "t".into(),
            pid: 0,
            api_url: format!("http://{}", listener.local_addr().unwrap()),
        };
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let connect = || crate::serve::sidecar::attach(&info, std::path::Path::new("s1"));
        let mut next = async || {
            let input = tokio::time::timeout(Duration::from_secs(10), input_rx.recv())
                .await
                .unwrap()
                .unwrap();
            match input.inner() {
                LoopInput::UserMessage(text) => text.clone(),
                other => panic!("not a message: {other:?}"),
            }
        };
        let mut app = App::new(crate::tui::TuiOptions {
            config_path: "/nonexistent/config.toml".into(),
            config: crate::config::SnippetConfig::default(),
            resume: None,
        });

        // The same words are already in the history, and this send happens while offline.
        let typed = Draft {
            text: "see [Pasted #1]".into(),
            pasted: vec![("[Pasted #1]".into(), "row\n".repeat(9_000))],
            files: vec![store_file(true, "Q3; [new].png", b"png").unwrap()],
        };
        let words = "see pasted text (9000 lines)";
        let mut state = crate::harness::HarnessState::blank("/tmp", None);
        state.events = vec![HarnessEvent::UserInput { text: words.into() }; 250];
        app.state = Some(state.clone());
        app.set_draft(typed.clone());
        app.submit();
        assert!(app.draft().is_empty());
        app.confirm_sent();
        assert_eq!(app.outbox.len(), 1);

        app.attached(connect().await.unwrap());
        let text = next().await;
        assert!(text.starts_with(&format!(
            "{words}\n\n[attached file — pasted text (9000 lines); "
        )));
        assert!(text.contains("[attached image — Q3 new .png; call view_image"));
        app.confirm_sent();
        assert_eq!(
            app.outbox.len(),
            1,
            "the older message with these words is not it"
        );

        // The connection drops before the session shows it. The repeat is not delivered again.
        app.attached(connect().await.unwrap());
        let plain = |text: &str| Draft {
            text: text.into(),
            ..Default::default()
        };
        app.send_draft(plain("next"));
        assert_eq!(next().await, "next");

        state.events.push(HarnessEvent::UserInput { text });
        sessions
            .import_session(&saved, "w", &state, &Default::default())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while app.outbox.len() > 1 {
                app.refresh_state().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(app.outbox[0].words, "next");
        assert!(
            app.events_start > 0,
            "the server sends only the newest events"
        );
        assert!(matches!(
            app.state.as_ref().unwrap().events.last(),
            Some(HarnessEvent::UserInput { text }) if !text.contains("<items")
        ));

        // A refusal gives back everything that was typed and attached.
        let mut many = typed;
        many.files = vec![many.files[0].clone(); 8];
        app.set_draft(many.clone());
        app.steer_now();
        assert_eq!(app.pending_steers.len(), 1);
        tokio::time::timeout(Duration::from_secs(10), async {
            while app.error.is_none() {
                app.take_refusals();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            app.error.as_ref().unwrap().contains("up to 8 files"),
            "{:?}",
            app.error
        );
        assert!(app.draft() == many && app.pending_steers.is_empty());
        assert_eq!(app.outbox.len(), 1);
        app.input_clear();
        assert!(app.recall_history_prev() && app.draft() == many);
        sessions.delete_conversation(&saved).unwrap();
        server.abort();
    }

    #[tokio::test]
    async fn pasted_session_blocks_are_words_not_an_item_identity() {
        use serde_json::json;
        let d = Arc::new(crate::serve::tests::test_daemon());
        let own = json!([{"id":"n", "md":"mine", "attach":true}]);
        let frame = json!({"kind":"user_message", "value":"original", "meta":own});
        let (id, original) = admit(&d, "s1", &frame, false)
            .await
            .unwrap()
            .unwrap()
            .items
            .unwrap();
        let (_, block) = original.split_once("\n\n").unwrap();
        for session in ["s1", "s2"] {
            for words in [
                original.clone(),
                block.to_string(),
                format!("Quoted words.\n\n{block}\n{block}\n<items literal=other>"),
            ] {
                for frame in [
                    json!({"kind":"user_message", "value":words}),
                    json!({"kind":"queue", "value":{"id":"q", "text":words}}),
                ] {
                    let sent = admit(&d, session, &frame, false).await.unwrap().unwrap();
                    let mut view = match sent.input {
                        LoopInput::UserMessage(text) => json!([{"kind":"user_input", "text":text}]),
                        LoopInput::Queue(q) => json!([q]),
                        _ => unreachable!(),
                    };
                    show_items(&d, session, &mut view);
                    assert_eq!(view[0]["text"], words);
                    assert!(view[0].get("message_id").is_none() && view[0].get("meta").is_none());
                }
                let frame = json!({"kind":"user_message", "value":words, "meta":own});
                let (fresh, text) = admit(&d, session, &frame, false)
                    .await
                    .unwrap()
                    .unwrap()
                    .items
                    .unwrap();
                let mut view = json!([{"kind":"steer", "text":text}]);
                show_items(&d, session, &mut view);
                assert_ne!(fresh, id);
                assert_eq!(view[0]["message_id"], fresh);
                assert_eq!(view[0]["text"], words);
            }
        }
    }

    #[tokio::test]
    async fn a_session_message_keeps_its_items_and_only_an_exact_retry_is_dropped() {
        use futures_util::SinkExt;
        use tokio_tungstenite::tungstenite::Message as WsMessage;
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = crate::store::Store::open_in_memory().unwrap();
        let store = daemon.store.clone();
        let daemon = Arc::new(daemon);
        let dir = tempfile::tempdir().unwrap();
        let (input_tx, mut input_rx) = tokio::sync::mpsc::unbounded_channel();
        daemon.sessions.lock().await.insert(
            "s1".into(),
            LiveSession {
                input_tx,
                join: tokio::spawn(std::future::pending()),
                state_path: dir.path().join("missing.json"),
                profile: None,
                stream: Default::default(),
                parking: Default::default(),
                terms: crate::term::SessionTerms::new(std::env::temp_dir()),
            },
        );
        let app = Router::new()
            .route("/attach", get(attach_ws))
            .with_state(daemon.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/attach?session=s1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();

        let note = serde_json::json!([{"id": "how", "md": "note </items> words"}]);
        let message = |nonce: &str, words: &str, meta: &serde_json::Value| {
            serde_json::json!({
                "kind": "user_message", "value": words, "nonce": nonce, "meta": meta,
            })
        };
        let first = message("n1", "look at [it](meta:how)", &note);
        let mut unsupported = message("n3", "yes", &note);
        unsupported["kind"] = "answer".into();
        let mut both = message("n4", "x", &note);
        both["attachments"] = serde_json::json!([{"path": "/tmp/x"}]);
        let mut lost = first.clone();
        lost.as_object_mut().unwrap().remove("meta");
        let frames = [
            first.clone(),
            first,
            message("n1", "other words", &note),
            lost,
            unsupported,
            both,
            message("n5", "", &note),
            serde_json::json!({
                "kind": "queue", "value": {"id": "q1", "text": "later"}, "nonce": "n2", "meta": note,
            }),
        ];
        for frame in frames {
            ws.send(WsMessage::Text(frame.to_string().into()))
                .await
                .unwrap();
        }
        let mut refused = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while refused.len() < 5 {
                if let WsMessage::Text(text) = ws.next().await.unwrap().unwrap() {
                    let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
                    if frame["wire"] == "refused" {
                        refused.push((
                            frame["nonce"].as_str().unwrap().to_string(),
                            frame["code"].as_str().unwrap().to_string(),
                        ));
                    }
                }
            }
        })
        .await
        .unwrap();
        let expected = [
            ("n1", "idempotency_conflict"),
            ("n1", "idempotency_conflict"),
            ("n3", "items_unsupported"),
            ("n4", "invalid_meta"),
            ("n5", "nothing_visible"),
        ]
        .map(|(nonce, code)| (nonce.to_string(), code.to_string()));
        assert_eq!(refused, expected);

        let mut next = async || {
            tokio::time::timeout(Duration::from_secs(10), input_rx.recv())
                .await
                .unwrap()
                .unwrap()
        };
        let sent = next().await;
        let LoopInput::UserMessage(text) = sent.inner() else {
            panic!("not a message: {sent:?}");
        };
        let queued = next().await;
        let LoopInput::Queue(item) = queued.inner() else {
            panic!("the retries reached the session: {queued:?}");
        };
        assert_eq!(item.id, "q1");
        server.abort();

        let event = HarnessEvent::UserInput { text: text.clone() };
        let mut page = wire_events(&[event]);
        show_items(&daemon, "s1", &mut page);
        assert_eq!(page[0]["text"], "look at [it](meta:how)");
        assert_eq!(page[0]["meta"][0]["kind"], "note");
        let id = page[0]["message_id"].as_str().unwrap();
        let human = ("human", crate::coordination::LOCAL_HUMAN_ID);
        let opened = crate::items::read(&store, human, id, "how").unwrap();
        assert_eq!(opened["md"], "note </items> words");
        assert_eq!(crate::session::request_label(text), "look at it");

        let mut queue = serde_json::json!([item]);
        show_items(&daemon, "s1", &mut queue);
        assert_eq!(queue[0]["text"], "later");
        assert_ne!(queue[0]["message_id"], page[0]["message_id"]);

        // A restart keeps only the store.
        let mut restarted = crate::serve::tests::test_daemon();
        restarted.store = store;
        let restarted = Arc::new(restarted);
        // The session never saved the message, so the retry is delivered with one set of items.
        let retry = message("n1", "look at [it](meta:how)", &note);
        let changed = message("n1", "look", &note);
        let refusal = admit(&restarted, "s1", &changed, false).await.err();
        assert_eq!(refusal.unwrap().code, "idempotency_conflict");
        let taken = admit(&restarted, "s1", &retry, false).await;
        let again = taken.ok().flatten().unwrap().items.unwrap().0;
        assert_ne!(again, id);
        assert!(crate::items::read(&restarted.store, human, id, "how").is_none());
        assert!(crate::items::read(&restarted.store, human, &again, "how").is_some());
        let repeated = admit(&restarted, "s1", &retry, false).await;
        assert!(repeated.is_ok_and(|admitted| admitted.is_none()));
    }

    #[tokio::test]
    async fn sockets_racing_on_one_nonce_send_one_message_and_refuse_the_rest() {
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = crate::store::Store::open_in_memory().unwrap();
        let daemon = Arc::new(daemon);
        let race = async |nonce: &str, frames: Vec<serde_json::Value>| {
            let sends = frames.into_iter().map(|mut frame| {
                frame["nonce"] = nonce.into();
                let daemon = daemon.clone();
                tokio::spawn(async move { admit(&daemon, "s1", &frame, false).await })
            });
            let (mut sent, mut dropped, mut refused) = (0, 0, 0);
            for send in futures_util::future::join_all(sends).await {
                match send.unwrap() {
                    Ok(Some(_)) => sent += 1,
                    Ok(None) => dropped += 1,
                    Err(refusal) => {
                        assert_eq!(refusal.code, "idempotency_conflict");
                        refused += 1;
                    }
                }
            }
            (sent, dropped, refused)
        };
        let words = |n: usize| serde_json::json!({"kind": "user_message", "value": n.to_string()});
        let items = |n: usize| {
            serde_json::json!({"kind": "user_message", "value": "see",
                "meta": [{"id": "n", "md": n.to_string(), "attach": true}]})
        };
        for round in 0..5 {
            let nonce = |name: &str| format!("{name}{round}");
            let many = |frame: &dyn Fn(usize) -> serde_json::Value| (0..8).map(frame).collect();
            assert_eq!(race(&nonce("words"), many(&words)).await, (1, 0, 7));
            assert_eq!(race(&nonce("items"), many(&items)).await, (1, 0, 7));
            assert_eq!(race(&nonce("same"), many(&|_| items(0))).await, (1, 7, 0));
        }
        let kept: i64 = daemon
            .store
            .with_connection(|c| {
                c.query_row("SELECT COUNT(*) FROM item_messages", [], |r| r.get(0))
            })
            .unwrap();
        assert_eq!(kept, 10, "a refused send keeps no items");
    }

    /// The installed app repeats a file message with the files written into its words.
    #[tokio::test]
    async fn a_retry_of_a_file_message_matches_in_either_form() {
        let mut daemon = crate::serve::tests::test_daemon();
        daemon.store = crate::store::Store::open_in_memory().unwrap();
        let daemon = Arc::new(daemon);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("report.pdf");
        std::fs::write(&path, b"%PDF").unwrap();
        let first = serde_json::json!({"kind": "user_message", "value": "look", "nonce": "n",
            "attachments": [{"path": path, "name": "Q3.pdf"}]});
        let sent = admit(&daemon, "s1", &first, false).await.ok().flatten();
        let LoopInput::UserMessage(text) = with_attachments(sent.unwrap().input, Some(&first))
        else {
            panic!("the message changed kind");
        };
        std::fs::remove_file(&path).unwrap();
        let written = serde_json::json!({"kind": "user_message", "value": text, "nonce": "n"});
        for retry in [&first, &written] {
            let retry = admit(&daemon, "s1", retry, false).await;
            assert!(retry.is_ok_and(|admitted| admitted.is_none()));
        }
        let other = serde_json::json!({"kind": "user_message", "value": "look", "nonce": "n"});
        assert!(admit(&daemon, "s1", &other, false).await.is_err());

        // It also reuses the nonce of a steer for the words it steered.
        let steer = serde_json::json!({"kind": "steer_queued", "value": "q1", "nonce": "s"});
        assert!(admit(&daemon, "s1", &steer, false).await.is_ok());
        let words = serde_json::json!({"kind": "user_message", "value": "words", "nonce": "s"});
        assert!(
            admit(&daemon, "s1", &words, false)
                .await
                .is_ok_and(|sent| sent.is_none())
        );

        // A view that cannot send must not use up a nonce either.
        let view = serde_json::json!({"kind": "user_message", "value": "x", "nonce": "v"});
        assert!(
            admit(&daemon, "s1", &view, true)
                .await
                .is_ok_and(|sent| sent.is_none())
        );
        assert!(
            admit(&daemon, "s1", &view, false)
                .await
                .is_ok_and(|sent| sent.is_some())
        );
    }

    #[tokio::test]
    async fn attach_sends_the_terminal_inventory_only_when_asked() {
        let empty = crate::term::SessionTerms::new(std::env::temp_dir());
        let busy = crate::term::SessionTerms::new(std::env::temp_dir());
        busy.get_or_create("7").unwrap().ensure(80, 24).unwrap();
        busy.get_or_create("9").unwrap();
        let busy_shells = serde_json::json!([
            { "id": "7", "alive": true },
            { "id": "9", "alive": false },
        ]);
        let is_list = |frame: &&serde_json::Value| frame["op"] == "list";
        for enc in ["", "&enc=gzip", "&enc=zstream"] {
            for (terms, shells) in [(&empty, &serde_json::json!([])), (&busy, &busy_shells)] {
                for flag in ["1", "true"] {
                    let query = format!("{enc}&term_inventory={flag}");
                    let frames = attach_frames(terms, &query).await;
                    assert_eq!(
                        frames[0],
                        serde_json::json!({ "wire": "term", "op": "list", "shells": shells }),
                        "{query}"
                    );
                    assert_eq!(frames.iter().filter(is_list).count(), 1, "{query}");
                }
                for flag in ["", "&term_inventory=0", "&term_inventory=false"] {
                    let query = format!("{enc}{flag}");
                    let frames = attach_frames(terms, &query).await;
                    assert!(!frames.is_empty(), "{query}");
                    assert_eq!(frames.iter().filter(is_list).count(), 0, "{query}");
                }
            }
        }
        assert!(empty.list().is_empty());
        busy.close("7");
    }

    #[test]
    fn approval_events_carry_the_id_their_alert_carries() {
        use crate::harness::{HarnessEvent, HarnessState, HarnessStatus};
        let db = crate::store::Store::open_in_memory().unwrap();
        let mut state = HarnessState::blank("/tmp", None);
        state.status = HarnessStatus::WaitingForInput;
        state.events = vec![
            HarnessEvent::UserInput { text: "go".into() },
            HarnessEvent::ApprovalRequest {
                tool_name: "bash".into(),
                summary: "git push".into(),
                index: 1,
                total: 1,
                title: None,
                reason: None,
                rule: None,
                command: None,
            },
        ];
        state.updated_at = "2026-12-23T16:00:00Z".into();
        db.import_session("s1", "k", &state, &Default::default())
            .unwrap();
        let mut window = wire_events_slice(&state.events, 1);
        apply_event_stamps(
            window.as_array_mut().unwrap(),
            1,
            db.event_stamps("s1", 1, 2).unwrap(),
        );
        let alert = db.current_attention("s1").unwrap().unwrap();
        assert_eq!(window[0]["request_id"], "1:2026-12-23T16:00:00Z");
        assert_eq!(window[0]["request_id"], alert["id"]);

        let id = |frame: &str| named_request(serde_json::from_str(frame).ok().as_ref());
        assert_eq!(id(r#"{"kind":"approve"}"#), None);
        assert_eq!(id(r#"{"kind":"approve","request_id":null}"#), None);
        assert_eq!(
            id(r#"{"kind":"deny","request_id":"1:x"}"#).as_deref(),
            Some("1:x")
        );
        assert_eq!(id(r#"{"kind":"deny","request_id":7}"#).as_deref(), Some(""));
    }

    #[test]
    fn attach_state_hides_only_internal_scheduled_wake_entries() {
        use crate::harness::{HarnessState, QueuedInput};
        let text = crate::envelope::Envelope::new("wake")
            .attr("wake_id", "test")
            .child("wake_note", "check once")
            .render();
        let mut saved = HarnessState::blank("/tmp", None);
        saved.queued_inputs = vec![
            QueuedInput {
                id: "wake:test".into(),
                text: text.clone(),
                source: None,
            },
            QueuedInput {
                id: "typed".into(),
                text,
                source: None,
            },
            QueuedInput {
                id: "normal".into(),
                text: "reply".into(),
                source: None,
            },
        ];
        let mut outgoing = saved.clone();
        outgoing.hide_scheduled_wake_queue_entries();
        let wire = serde_json::to_value(outgoing).unwrap();
        let ids: Vec<_> = wire["queued_inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["typed", "normal"]);
        assert_eq!(saved.queued_inputs.len(), 3);
    }

    fn signals_for(
        stream: &crate::llm::StreamHandle,
    ) -> (AttachSignals, tokio::sync::watch::Sender<()>) {
        let (session_tx, session) = tokio::sync::watch::channel(());
        let signals = AttachSignals {
            session,
            stream: crate::llm::StreamBuffer::changes(stream),
            term: None,
            session_woke: false,
        };
        (signals, session_tx)
    }

    #[tokio::test]
    async fn stream_append_wakes_push_before_fallback_tick() {
        let stream: crate::llm::StreamHandle =
            Arc::new(std::sync::Mutex::new(crate::llm::StreamBuffer::default()));
        let (mut signals, _session_tx) = signals_for(&stream);
        signals.mark_seen();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), signals.changed())
                .await
                .is_err()
        );
        let writer = stream.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            crate::llm::StreamBuffer::append(&writer, "hi");
        });
        let started = tokio::time::Instant::now();
        tokio::time::timeout(PUSH_FALLBACK_TICK, signals.changed())
            .await
            .expect("append must wake the push");
        assert!(started.elapsed() < PUSH_FALLBACK_TICK / 2);
        assert!(
            !signals.mark_seen(),
            "a stream change must not force a store read"
        );
    }

    #[tokio::test]
    async fn signal_between_mark_and_wait_is_not_lost() {
        let stream: crate::llm::StreamHandle =
            Arc::new(std::sync::Mutex::new(crate::llm::StreamBuffer::default()));
        let (mut signals, session_tx) = signals_for(&stream);
        signals.mark_seen();
        session_tx.send_replace(());
        tokio::time::timeout(Duration::from_millis(50), signals.changed())
            .await
            .expect("pending signal wakes at once");
        assert!(
            signals.mark_seen(),
            "a session change must trigger a state check"
        );
    }

    #[test]
    fn websocket_user_and_queue_inputs_expand_multiple_attachments() {
        let dir = tempfile::tempdir().unwrap();
        let report = dir.path().join("report.pdf");
        let image = dir.path().join("screen.png");
        std::fs::write(&report, b"%PDF").unwrap();
        std::fs::write(&image, b"png").unwrap();
        let report_path = report.to_string_lossy().into_owned();
        let image_path = image.to_string_lossy().into_owned();
        let mut raw = serde_json::json!({
            "kind": "user_message",
            "value": "look",
            "attachments": [
                {"path": report_path, "name": "Q3 report.pdf"},
                {"path": image_path}
            ]
        });

        let parsed: LoopInput = serde_json::from_value(raw.clone()).unwrap();
        let input = with_attachments(parsed, Some(&raw));
        let LoopInput::UserMessage(text) = input else {
            panic!("user message input changed kind");
        };
        assert!(
            text.starts_with("look\n\n[attached file — Q3 report.pdf;"),
            "{text}"
        );
        assert!(text.contains("[attached image — call view_image"), "{text}");
        let paths: Vec<String> = crate::attachments::parse(&text)
            .into_iter()
            .map(|a| a.path)
            .collect();
        assert_eq!(paths, vec![report_path, image_path]);

        raw["kind"] = serde_json::json!("queue");
        raw["value"] = serde_json::json!({"id": "q", "text": "queued"});
        let parsed: LoopInput = serde_json::from_value(raw.clone()).unwrap();
        let queued = with_attachments(parsed, Some(&raw));
        let LoopInput::Queue(item) = queued else {
            panic!("queue input changed kind");
        };
        assert_eq!(crate::attachments::parse(&item.text).len(), 2);
    }

    #[test]
    fn websocket_attachment_validation_failure_stays_an_inline_notice() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("valid.pdf");
        std::fs::write(&file, b"%PDF").unwrap();
        let valid = file.to_string_lossy().into_owned();
        let missing = dir
            .path()
            .join("missing.pdf")
            .to_string_lossy()
            .into_owned();
        let raw = serde_json::json!({"attachments": [{"path": missing}]});
        let input = with_attachments(LoopInput::UserMessage("look".into()), Some(&raw));
        let LoopInput::UserMessage(text) = input else {
            panic!("user message input changed kind");
        };
        assert!(
            text.starts_with("look\n\n[attachment not delivered: attachment not found:"),
            "{text}"
        );

        let too_many = serde_json::json!({
            "attachments": (0..=crate::attachments::MAX_PER_MESSAGE)
                .map(|_| serde_json::json!({"path": valid}))
                .collect::<Vec<_>>()
        });
        let input = with_attachments(LoopInput::UserMessage("look".into()), Some(&too_many));
        let LoopInput::UserMessage(text) = input else {
            panic!("user message input changed kind");
        };
        assert!(
            text.contains(&format!(
                "at most {} attachments per message",
                crate::attachments::MAX_PER_MESSAGE
            )),
            "{text}"
        );
    }
}

fn stream_frame(
    append: bool,
    text: &str,
    thinking: &str,
    visible: bool,
    voice: bool,
) -> serde_json::Value {
    let mut frame = serde_json::json!({
        "wire": "stream",
        "text": text,
        "thinking": thinking,
        "text_visible": visible,
    });
    if append {
        frame["append"] = true.into();
    }
    if voice {
        frame["voice"] = true.into();
    }
    frame
}

#[cfg(test)]
mod stream_frame_tests {
    use super::{SessionCounts, compute_session_counts, stream_frame};

    #[test]
    fn voice_flag_only_on_voice_turns() {
        let voice = stream_frame(false, "hi", "", true, true);
        assert_eq!(voice["voice"], true);
        let plain = stream_frame(true, "hi", "", true, false);
        assert!(plain.get("voice").is_none());
        assert_eq!(plain["append"], true);
    }

    #[test]
    fn compute_session_counts_reads_diff_stats_and_bg_processes() {
        let tmp = tempfile::tempdir().unwrap();
        let store = crate::store::Store::open_in_memory().unwrap();
        store
            .save_session_scalar(
                "s1",
                "k1",
                &tmp.path().display().to_string(),
                Some("t"),
                "idle",
                "{}",
                "2026-01-01T00:00:00Z",
                "2026-01-01T00:00:00Z",
            )
            .unwrap();
        store.record_turn_changes("s1", 4, 10, 2).unwrap();

        let counts = compute_session_counts(&store, "s1", tmp.path());
        assert_eq!(
            counts,
            SessionCounts {
                changed_files: 4,
                open_prs: 0,
                processes: 0,
            }
        );

        let pid = std::process::id();
        crate::bg::record(tmp.path(), "p1", "sleep 10", None, pid, None).unwrap();
        let counts = compute_session_counts(&store, "s1", tmp.path());
        assert_eq!(counts.processes, 1);
    }
}

fn with_text(input: LoopInput, text: &str) -> LoopInput {
    match input {
        LoopInput::UserMessage(_) => LoopInput::UserMessage(text.to_string()),
        LoopInput::Queue(item) => LoopInput::Queue(crate::harness::QueuedInput {
            text: text.to_string(),
            ..item
        }),
        other => other,
    }
}

fn changed_retry() -> crate::items::Refusal {
    crate::items::Refusal::new(
        "idempotency_conflict",
        "this nonce already belongs to a different message; nothing was sent",
    )
}

fn refused_frame(val: &serde_json::Value, refusal: &crate::items::Refusal) -> serde_json::Value {
    serde_json::json!({
        "wire": "refused",
        "input": val["kind"],
        "nonce": val["nonce"],
        "error": refusal.message,
        "code": refusal.code,
        "item": refusal.item,
    })
}

/// A frame accepted for delivery.
struct Admitted {
    input: LoopInput,
    /// The message id and the text that carries it, when the message has items.
    items: Option<(String, String)>,
    /// Settles the claim once the session has saved the message.
    receipt: Option<crate::admission::Receipt>,
    /// The nonce to give back if the session does not take the input.
    claimed: Option<String>,
}

/// User messages and approval or question answers are retried across reconnects.
fn is_retried(kind: &str) -> bool {
    matches!(
        kind,
        "user_message"
            | "answer"
            | "approve"
            | "approve_all"
            | "approve_rule"
            | "deny"
            | "queue"
            | "unqueue"
            | "steer_queued"
            | "drop_queued"
    )
}

/// Check a frame and claim its nonce, keeping its items in the same save. `None` is a
/// frame to drop: this exact one was already accepted, or it is not an input.
async fn admit(
    daemon: &Shared,
    session: &str,
    val: &serde_json::Value,
    read_only: bool,
) -> Result<Option<Admitted>, crate::items::Refusal> {
    use crate::admission::Admission;
    use crate::items::Refusal;
    let kind = val["kind"].as_str().unwrap_or_default();
    let words = match kind {
        "user_message" | "answer" => val["value"].as_str(),
        "queue" => val["value"]["text"].as_str(),
        _ => None,
    };
    let has_items = super::has_items(&val["meta"]);
    let mut meta: Vec<crate::items::Input> = Vec::new();
    if has_items {
        if !matches!(kind, "user_message" | "queue") {
            return Err(Refusal::new("items_unsupported", super::ITEMS_UNSUPPORTED));
        }
        if words.is_none() {
            return Err(Refusal::new(
                "invalid_meta",
                "the message has no text field",
            ));
        }
        if read_only {
            return Err(Refusal::new(
                "read_only",
                "this view cannot send; nothing was sent",
            ));
        }
        if super::has_items(&val["attachments"]) {
            return Err(Refusal::new(
                "invalid_meta",
                "meta cannot accompany attachments",
            ));
        }
        meta = serde_json::from_value(val["meta"].clone())
            .map_err(|error| Refusal::new("invalid_meta", error.to_string()))?;
    }
    if read_only {
        return Ok(None);
    }
    let input = match serde_json::from_value::<LoopInput>(val.clone()) {
        Ok(input) => input,
        Err(error) if has_items => return Err(Refusal::new("invalid_meta", error.to_string())),
        Err(_) => return Ok(None),
    };
    // A retry can move from the queue to a plain message, so only the content counts.
    let fingerprint = words.map(|words| {
        use sha2::Digest;
        let content = if has_items {
            serde_json::json!([words.trim(), val["meta"]])
        } else {
            let (words, paths) = crate::attachments::words_and_paths(words, &val["attachments"]);
            serde_json::json!(["text", words, paths])
        };
        format!("{:x}", sha2::Sha256::digest(content.to_string().as_bytes()))
    });
    let nonce = val["nonce"].as_str().filter(|_| is_retried(kind));
    let unsaved = |error: crate::store::StoreError| {
        Refusal::new("item_not_saved", format!("nothing was sent: {error}"))
    };
    let request = crate::admission::Request {
        session,
        nonce,
        fingerprint: fingerprint.as_deref(),
        owner: &daemon.admission_owner,
    };
    match daemon.store.earlier_request(&request).map_err(unsaved)? {
        Some(Admission::Conflict) => return Err(changed_retry()),
        Some(_) => return Ok(None),
        None => {}
    }
    let mut items = None;
    let mut pinned = None;
    if has_items {
        let words = words.unwrap_or_default().to_string();
        crate::items::normalize(&words, &mut meta)?;
        let store = daemon.store.clone();
        // Uploads reach 1 GB, so copying and hashing stays off the async workers.
        let (body, list) = tokio::task::spawn_blocking(move || {
            let sender = [(
                "human".to_string(),
                crate::coordination::LOCAL_HUMAN_ID.to_string(),
            )];
            crate::items::prepare(&store, &sender, &words, &meta)
        })
        .await
        .map_err(|error| Refusal::new("item_not_saved", error.to_string()))??;
        items = Some(crate::items::address_message(&body, &list));
        pinned = Some(list);
    }
    let kept = items.as_ref().zip(pinned.as_ref());
    // An approval is never taken over after a restart: it could approve something newer.
    let recoverable = words.is_some();
    // Another socket may have claimed the nonce while the files were copied.
    match daemon
        .admit_request(
            session,
            nonce,
            fingerprint.as_deref(),
            recoverable,
            kept.map(|((id, _), list)| (id.as_str(), list)),
        )
        .map_err(unsaved)?
    {
        Admission::New => {}
        Admission::Replay => return Ok(None),
        Admission::Conflict => return Err(changed_retry()),
    }
    let mut input = input;
    if !has_items {
        let text = match &mut input {
            LoopInput::UserMessage(text)
            | LoopInput::Answer(text)
            | LoopInput::Notice(HarnessEvent::UserInput { text } | HarnessEvent::Steer { text }) => {
                Some(text)
            }
            LoopInput::Queue(item) => Some(&mut item.text),
            _ => None,
        };
        if let Some(text) = text.filter(|text| text.contains("<items ")) {
            *text = crate::items::quote_item_blocks(text);
        }
    }
    Ok(Some(Admitted {
        input,
        items,
        receipt: nonce
            .filter(|_| recoverable)
            .map(|nonce| crate::admission::Receipt {
                session: session.to_string(),
                nonce: nonce.to_string(),
            }),
        claimed: nonce.map(str::to_string),
    }))
}

fn with_attachments(input: LoopInput, raw: Option<&serde_json::Value>) -> LoopInput {
    let Some(list) = raw.and_then(|v| v.get("attachments")) else {
        return input;
    };
    let attach = |text: String| -> String {
        match serde_json::from_value::<Vec<crate::attachments::AttachmentInput>>(list.clone())
            .map_err(|e| e.to_string())
            .and_then(|inputs| crate::attachments::resolve(&inputs))
        {
            Ok(found) => crate::attachments::with_markers(&text, &found),
            Err(error) => format!("{}\n\n[attachment not delivered: {error}]", text.trim()),
        }
    };
    match input {
        LoopInput::UserMessage(text) => LoopInput::UserMessage(attach(text)),
        LoopInput::Queue(mut item) => {
            item.text = attach(item.text);
            LoopInput::Queue(item)
        }
        other => other,
    }
}
