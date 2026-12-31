//! What the composer sends. Files travel as message items, never as text, and a message
//! is kept until the session shows it, so a dropped connection can send it again.

use serde_json::{Value, json};

use super::app::*;
use super::transcript::strip_attachment_markers;
use crate::harness::{HarnessEvent, HarnessStatus, LoopInput, QueuedInput};

/// A file already stored for sending, so every retry names the same copy.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Attachment {
    pub(crate) image: bool,
    pub(crate) name: String,
    pub(crate) reference: String,
}

/// Everything in the composer.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Draft {
    pub(crate) text: String,
    pub(crate) pasted: Vec<(String, String)>,
    pub(crate) files: Vec<Attachment>,
}

pub(crate) enum Form {
    Message,
    Queue(String),
    /// Holds the question it answers.
    Answer(Option<Value>),
}

pub(crate) struct Outgoing {
    pub(crate) form: Form,
    pub(crate) words: String,
    pub(crate) files: Vec<Attachment>,
    pub(crate) nonce: String,
    pub(crate) draft: Draft,
    /// Handed to a connection at least once.
    pub(crate) sent: bool,
    /// Events the session already had, which cannot be this message.
    pub(crate) seen: usize,
}

/// A paste past this many characters is a file the agent reads selectively.
const PASTE_FILE_CHARS: usize = 30_000;
const PASTE_BLOCK_CHARS: usize = 600;
const PASTE_BLOCK_LINES: usize = 8;

/// A session text as it was typed, so a message can be found again.
fn typed(text: &str) -> String {
    strip_attachment_markers(&crate::items::session_words(text))
        .trim()
        .to_string()
}

// Drafts have not passed through the session's literal-block quoting yet.
fn draft_words(text: &str) -> String {
    typed(&crate::items::quote_item_blocks(text))
}

/// A short paste goes inline; a longer one between markers the transcript folds into a card.
fn inline_paste(content: &str) -> String {
    let body = content.trim_end();
    let lines = body.lines().count().max(1);
    if lines >= PASTE_BLOCK_LINES || body.chars().count() >= PASTE_BLOCK_CHARS {
        format!("\n[pasted text — {lines} lines]\n{body}\n[/pasted text]\n")
    } else {
        body.to_string()
    }
}

fn oversize(content: &str) -> bool {
    content.trim_end().chars().count() > PASTE_FILE_CHARS
}

pub(crate) fn store_file(image: bool, name: &str, bytes: &[u8]) -> Result<Attachment, String> {
    if bytes.len() > crate::scratch::MAX_UPLOAD_FILE_BYTES {
        return Err("the file is over 1 GB".to_string());
    }
    let ext = crate::scratch::upload_ext(Some(name), if image { "png" } else { "bin" });
    let path = crate::scratch::store_upload(bytes, ext).map_err(|e| e.message)?;
    let reference = crate::scratch::upload_ref(&path).ok_or("the stored file has no name")?;
    Ok(Attachment {
        image,
        name: name
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .take(crate::items::MAX_TITLE_CHARS)
            .collect(),
        reference,
    })
}

impl Draft {
    pub(crate) fn is_empty(&self) -> bool {
        self.text.trim().is_empty() && self.files.is_empty()
    }

    /// The text with every paste put back in place.
    pub(crate) fn words(&self) -> String {
        self.expand(inline_paste)
    }

    fn expand(&self, mut paste: impl FnMut(&str) -> String) -> String {
        let mut out = self.text.clone();
        for (chip, content) in &self.pasted {
            if out.contains(chip) {
                out = out.replace(chip, &paste(content));
            }
        }
        out.trim().to_string()
    }

    /// The words and files of a message. A huge paste becomes a file named in its place.
    fn message(&self) -> Result<(String, Vec<Attachment>), String> {
        let mut files = Vec::new();
        let mut failed = None;
        let words = self.expand(|content| {
            if !oversize(content) {
                return inline_paste(content);
            }
            let body = content.trim_end();
            let title = format!("pasted text ({} lines)", body.lines().count().max(1));
            match store_file(false, "paste.txt", body.as_bytes()) {
                Ok(file) => {
                    files.push(Attachment {
                        name: title.clone(),
                        ..file
                    });
                    title
                }
                Err(error) => {
                    failed = Some(error);
                    String::new()
                }
            }
        });
        files.extend(self.files.iter().cloned());
        failed.map_or(Ok((words, files)), Err)
    }
}

impl Outgoing {
    pub(crate) fn frame(&self) -> Value {
        let mut frame = match &self.form {
            Form::Message => json!({"kind": "user_message", "value": self.words, "via": "tui"}),
            Form::Queue(id) => json!({"kind": "queue", "value": {"id": id, "text": self.words}}),
            Form::Answer(_) => json!({"kind": "answer", "value": self.words, "via": "tui"}),
        };
        frame["nonce"] = json!(self.nonce);
        if !self.files.is_empty() {
            frame["meta"] = self
                .files
                .iter()
                .enumerate()
                .map(|(index, file)| {
                    json!({"id": format!("file{}", index + 1), "ref": file.reference,
                        "title": file.name, "attach": true})
                })
                .collect();
        }
        frame
    }

    /// What to show until the session has it. Only drawn on this screen, never sent.
    pub(crate) fn shown(&self) -> String {
        let mut out = self.words.clone();
        for file in &self.files {
            let kind = if file.image { "image" } else { "file" };
            let name = crate::attachments::clean_name(&file.name);
            out.push_str(&format!("\n[attached {kind} — {name}; /{name}]"));
        }
        out.trim().to_string()
    }

    fn queued(&self) -> Option<QueuedInput> {
        let Form::Queue(id) = &self.form else {
            return None;
        };
        Some(QueuedInput {
            id: id.clone(),
            text: self.shown(),
            source: None,
        })
    }
}

impl App {
    pub(crate) fn draft(&self) -> Draft {
        Draft {
            text: self.input.clone(),
            pasted: self.pasted_blocks.clone(),
            files: self.attachments.clone(),
        }
    }

    pub(crate) fn set_draft(&mut self, draft: Draft) {
        self.input_set(draft.text);
        self.pasted_blocks = draft.pasted;
        self.attachments = draft.files;
    }

    /// Send the draft now: it answers a waiting session, steers a running one or starts a turn.
    pub(crate) fn send_draft(&mut self, draft: Draft) {
        self.scroll = 0;
        let waiting = self
            .state
            .as_ref()
            .is_some_and(|s| s.status == HarnessStatus::WaitingForInput);
        if self.agent_alive() && waiting {
            if let Some(words) = self.answer_words(&draft) {
                self.send_answer(words);
                self.keep_files(draft.files);
            }
            return;
        }
        self.send_as(Form::Message, draft);
    }

    /// Hold the draft in the session's queue until the current run ends.
    pub(crate) fn queue_draft(&mut self, draft: Draft) {
        self.send_as(Form::Queue(uuid::Uuid::new_v4().to_string()), draft);
    }

    /// Hand the draft to the running turn, on screen until the session shows it.
    pub(crate) fn steer_draft(&mut self, draft: Draft) {
        let before = self.outbox.len();
        self.send_draft(draft);
        if let Some(sent) = self.outbox.get(before) {
            self.pending_steers.push(sent.shown());
        }
    }

    pub(crate) fn send_answer(&mut self, words: String) {
        let question = self.state.as_ref().and_then(|s| s.pending_question.clone());
        let draft = Draft {
            text: words.clone(),
            ..Default::default()
        };
        self.post(Form::Answer(question), words, Vec::new(), draft);
    }

    /// An answer is words only. Without any, the draft stays in the composer.
    pub(crate) fn answer_words(&mut self, draft: &Draft) -> Option<String> {
        let refused = if draft.pasted.iter().any(|(_, content)| oversize(content)) {
            "That paste is too long for an answer. Answer in words, then send it as a message."
        } else if draft.text.trim().is_empty() {
            "Answer in words first. The file can follow as its own message."
        } else {
            return Some(draft.words());
        };
        self.set_draft(draft.clone());
        self.status = refused.to_string();
        None
    }

    /// Put files an answer could not carry back in the composer.
    pub(crate) fn keep_files(&mut self, files: Vec<Attachment>) {
        if !files.is_empty() {
            self.attachments = files;
            self.status = "Answer sent. Press Enter to send the file as well.".to_string();
        }
    }

    fn send_as(&mut self, form: Form, draft: Draft) {
        match draft.message() {
            Ok((words, files)) => self.post(form, words, files, draft),
            Err(error) => {
                self.set_draft(draft);
                self.error = Some(format!("Not sent: {error}"));
            }
        }
    }

    fn post(&mut self, form: Form, words: String, files: Vec<Attachment>, draft: Draft) {
        let seen = match &self.state {
            Some(state) => self.events_start + state.events.len(),
            None => crate::session::read_session_state(&self.active_state_path)
                .map_or(0, |state| state.events.len()),
        };
        let starts_turn = !matches!(form, Form::Queue(_));
        self.outbox.push(Outgoing {
            form,
            words,
            files,
            nonce: uuid::Uuid::new_v4().to_string(),
            draft,
            sent: false,
            seen,
        });
        if self.agent_alive() {
            let last = self.outbox.len() - 1;
            self.hand_over(last);
        } else {
            self.spawn_loop(true);
        }
        self.show_queued();
        if starts_turn {
            // Busy until the state catches up, so a fast follow-up queues instead of steering.
            self.sent_turn_pending = true;
            self.was_busy = true;
        }
    }

    fn hand_over(&mut self, from: usize) {
        let Some(attach) = &self.sidecar_attach else {
            return;
        };
        for message in &mut self.outbox[from..] {
            if attach.send_frame(&message.frame()).is_err() {
                return;
            }
            message.sent = true;
        }
    }

    /// Send everything unconfirmed over a new connection. The session drops what it already has.
    pub(crate) fn resend_outbox(&mut self) {
        if self.outbox.is_empty() {
            return;
        }
        self.hand_over(0);
        if self
            .outbox
            .iter()
            .any(|message| !matches!(message.form, Form::Queue(_)))
        {
            self.sent_turn_pending = true;
            self.was_busy = true;
        }
    }

    /// Forget messages the session's own state now shows. Inputs are taken in order, so
    /// a later one arriving settles those before it.
    pub(crate) fn confirm_sent(&mut self) {
        let Some(state) = self.state.as_ref().filter(|_| !self.outbox.is_empty()) else {
            return;
        };
        let start = self.events_start;
        let total = start + state.events.len();
        let mut next = 0;
        let mut settled = 0;
        for (index, message) in self.outbox.iter_mut().enumerate() {
            // A rewind makes the history shorter than it was at the send.
            message.seen = message.seen.min(total).max(next);
            if !message.sent {
                continue;
            }
            let words = draft_words(&message.words);
            let found = state.events[message.seen.saturating_sub(start)..]
                .iter()
                .position(|event| {
                    matches!(event, HarnessEvent::UserInput { text } | HarnessEvent::Steer { text }
                    if typed(text) == words)
                });
            let held = match &message.form {
                Form::Message => false,
                Form::Queue(id) => state.queued_inputs.iter().any(|item| item.id == *id),
                Form::Answer(question) => question.is_some() && state.pending_question != *question,
            };
            if let Some(offset) = found {
                next = message.seen.max(start) + offset + 1;
            }
            if found.is_some() || held {
                settled = index + 1;
            }
        }
        self.outbox.drain(..settled);
    }

    /// Keep unconfirmed queue entries on screen when a state arrives without them.
    pub(crate) fn show_queued(&mut self) {
        let Some(state) = self.state.as_mut() else {
            return;
        };
        for item in self.outbox.iter().filter_map(Outgoing::queued) {
            if state.queued_inputs.iter().all(|held| held.id != item.id) {
                state.queued_inputs.push(item);
            }
        }
    }

    pub(crate) fn drop_queue(&mut self) {
        self.outbox
            .retain(|message| !matches!(message.form, Form::Queue(_)));
        let _ = self.send_loop_input(LoopInput::DropQueued);
    }

    pub(crate) fn take_refusals(&mut self) {
        let mut frames = Vec::new();
        if let Some(attach) = self.sidecar_attach.as_mut() {
            while let Ok(frame) = attach.refused_rx.try_recv() {
                frames.push(frame);
            }
        }
        for frame in frames {
            self.refused(&frame);
        }
    }

    /// Nothing was saved, so the words and files go back to the person.
    pub(crate) fn refused(&mut self, frame: &Value) {
        let Some(index) = self
            .outbox
            .iter()
            .position(|message| frame["nonce"] == message.nonce.as_str())
        else {
            return;
        };
        let message = self.outbox.remove(index);
        let shown = message.shown();
        if let Some(steer) = self.pending_steers.iter().position(|text| *text == shown) {
            self.pending_steers.remove(steer);
        }
        if let (Form::Queue(id), Some(state)) = (&message.form, self.state.as_mut()) {
            state.queued_inputs.retain(|item| item.id != *id);
        }
        self.sent_turn_pending = false;
        // Said in terms of files, since the composer never mentions items.
        let reason = match frame["code"].as_str() {
            Some("too_many_items") => "a message can carry up to 8 files",
            Some("source_unavailable") => "a file is no longer stored. Attach it again",
            Some("missing_item") => "the text has a link starting with meta:. Take it out first",
            Some(_) if message.files.is_empty() => "it could not be saved. Try again",
            Some(_) => "the files could not be saved. Try again",
            None => frame["error"].as_str().unwrap_or("the session refused it"),
        };
        self.error = Some(format!("Not sent: {reason}"));
        if self.draft().is_empty() {
            self.set_draft(message.draft);
        } else {
            self.status = "Press Up to get the message back.".to_string();
        }
    }

    pub(crate) fn prune_pending_steers(&mut self) {
        let Some(state) = self.state.as_ref() else {
            return;
        };
        self.pending_steers.retain(|pending| {
            let pending = draft_words(pending);
            !state.events.iter().rev().any(|event| {
                matches!(event, HarnessEvent::Steer { text } | HarnessEvent::UserInput { text }
                    if typed(text) == pending)
            })
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(form: Form, words: &str, seen: usize) -> Outgoing {
        Outgoing {
            form,
            words: words.into(),
            files: Vec::new(),
            nonce: uuid::Uuid::new_v4().to_string(),
            draft: Draft::default(),
            sent: true,
            seen,
        }
    }

    fn app() -> App {
        let mut app = App::new(super::super::TuiOptions {
            config_path: "/nonexistent/config.toml".into(),
            config: crate::config::SnippetConfig::default(),
            resume: None,
        });
        app.state = Some(crate::harness::HarnessState::blank("/tmp", None));
        app
    }

    #[test]
    fn a_message_is_settled_only_by_its_own_place_in_the_session() {
        let mut app = app();
        let ok = || HarnessEvent::UserInput { text: "ok".into() };
        app.state.as_mut().unwrap().events = vec![ok(), ok()];
        app.outbox = vec![
            message(Form::Message, "ok", 1),
            message(Form::Message, "ok", 1),
            message(Form::Queue("q1".into()), "later", 1),
        ];
        app.confirm_sent();
        assert_eq!(app.outbox.len(), 2, "one event settles one message");
        app.confirm_sent();
        assert_eq!(app.outbox.len(), 2);

        // An entry not yet in the session's queue stays on screen until it is.
        app.show_queued();
        app.show_queued();
        assert_eq!(app.held_queue().len(), 1);
        app.confirm_sent();
        assert!(app.outbox.is_empty());
    }

    #[test]
    fn an_answer_is_words_and_its_file_stays_in_the_composer() {
        let mut app = app();
        let file = store_file(false, "notes.txt", b"notes").unwrap();
        let mut draft = Draft {
            files: vec![file.clone()],
            ..Default::default()
        };
        assert_eq!(app.answer_words(&draft), None);
        assert_eq!(app.draft(), draft);
        draft.text = "yes".into();
        assert_eq!(app.answer_words(&draft).as_deref(), Some("yes"));
        app.keep_files(draft.files);
        assert_eq!(app.attachments, [file]);

        let mut answer = message(Form::Answer(Some(json!("which?"))), "yes", 0);
        answer.sent = false;
        assert_eq!(answer.frame()["kind"], "answer");
        assert!(answer.frame().get("meta").is_none());
        app.outbox = vec![answer];
        app.confirm_sent();
        assert_eq!(app.outbox.len(), 1, "never sent, so nothing can settle it");
    }
}
