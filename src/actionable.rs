//! Builders for the machine-actionable error contract shared by desk and
//! coordination tools. Raw SQLite errors are deliberately logged, not returned:
//! their text can contain schema or statement fragments and is not a stable API.

use serde_json::{Value, json};
use uuid::Uuid;

use crate::store::StoreError;
use crate::tools::{ActionableError, ToolError};

pub fn next_action(tool: &str, arguments: Value, reason: &str) -> Value {
    json!({"tool": tool, "arguments": arguments, "reason": reason})
}

pub fn simple_action(action: &str, reason: &str) -> Value {
    json!({"action": action, "reason": reason})
}

pub fn invalid_input(
    code: &str,
    message: impl Into<String>,
    field: &str,
    allowed_next_actions: Vec<Value>,
) -> ToolError {
    ToolError::actionable(
        ActionableError::new(code, message)
            .field(field)
            .retryable(false)
            .allowed_next_actions(allowed_next_actions)
            .correlation_id(new_correlation_id()),
    )
}

pub fn new_correlation_id() -> String {
    format!("err-{}", Uuid::new_v4())
}

fn with_context(
    mut error: ActionableError,
    operation: &str,
    details: Option<Value>,
) -> ActionableError {
    let mut context = json!({"operation": operation});
    if let (Some(object), Some(extra)) = (context.as_object_mut(), details.clone()) {
        object.insert("subject".into(), extra);
    }
    error.details = Some(match error.details.take() {
        Some(Value::Object(mut specific)) => {
            specific.insert("operation".into(), json!(operation));
            if let Some(extra) = details {
                specific.insert("subject".into(), extra);
            }
            Value::Object(specific)
        }
        Some(specific) => json!({"operation": operation, "subject": details, "detail": specific}),
        None => context,
    });
    if error.correlation_id.is_none() {
        error.correlation_id = Some(new_correlation_id());
    }
    error
}

fn internal_store_error(
    operation: &str,
    details: Option<Value>,
    log: Option<String>,
) -> ActionableError {
    let correlation = new_correlation_id();
    if let Some(error) = log {
        eprintln!("[coordination:{correlation}] {operation}: {error}");
    }
    with_context(
        ActionableError::new(
            "coordination_store_error",
            "The coordination store could not complete the operation. Retry once; if it persists, report the correlation id.",
        )
        .retryable(true)
        .allowed_next_actions(vec![
            simple_action("retry_once", "the failure may be transient"),
            simple_action("report_correlation_id", "the operator can correlate the service log with this failure"),
        ])
        .correlation_id(correlation),
        operation,
        details,
    )
}

/// Convert a store failure into the public contract. Safe domain messages are
/// preserved verbatim; internal database details stay in the service log.
pub fn store_error(err: StoreError, operation: &str, subject: Option<Value>) -> ActionableError {
    match err {
        StoreError::InvalidInput(message) => with_context(
            ActionableError::new("coordination_invalid_input", message)
                .retryable(false)
                .allowed_next_actions(vec![simple_action(
                    "correct_input",
                    "correct the named input and retry the call",
                )]),
            operation,
            subject,
        ),
        StoreError::Refused(error) => with_context(*error, operation, subject),
        StoreError::AlreadyTerminal { id, status } => with_context(
            ActionableError::new(
                "task_already_terminal",
                format!("task {id} was already terminal ({status}); refusing to overwrite its result"),
            )
            .field("task_id")
            .retryable(false)
            .allowed_next_actions(vec![
                next_action("task.inspect", json!({"task_id": id}), "read the terminal receipt"),
            ])
            .details(json!({"status": status})),
            operation,
            subject,
        ),
        StoreError::NotRetryable { id, status } => with_context(
            ActionableError::new(
                "task_not_retryable",
                format!("task {id} is {status}; finished work cannot be retried"),
            )
            .field("task_id")
            .retryable(false)
            .allowed_next_actions(vec![
                next_action("task.inspect", json!({"task_id": id}), "inspect the terminal task before deciding what to file next"),
            ])
            .details(json!({"status": status})),
            operation,
            subject,
        ),
        StoreError::WorkerBusy { id, session } => with_context(
            ActionableError::new(
                "task_worker_busy",
                format!("task {id} is still being worked in session {session}; message it, or wait for it to stop"),
            )
            .field("task_id")
            .retryable(true)
            .allowed_next_actions(vec![
                next_action("read.session", json!({"session_id": session}), "check whether the worker is still active"),
                simple_action("retry_later", "retry after the worker stops or reports"),
            ])
            .details(json!({"session_id": session})),
            operation,
            subject,
        ),
        StoreError::StaleTaskState { task_id, expected, actual } => with_context(
            ActionableError::new(
                "task_stale_revision",
                format!("task {task_id} ledger is at version {actual}, not {expected}; read it again and resend your patch"),
            )
            .field("expected_version")
            .retryable(false)
            .allowed_next_actions(vec![
                next_action("task.ledger", json!({"task_id": task_id}), "read the current ledger version"),
                simple_action("retry_with_current_revision", "apply the patch to the current version"),
            ])
            .details(json!({"expected": expected, "actual": actual})),
            operation,
            subject,
        ),
        StoreError::HumanReviewRequired(task_id) => with_context(
            ActionableError::new(
                "task_human_review_required",
                format!("Task {task_id} requires a human verdict. Show the report to its requester; use the task’s review controls to approve, request changes, or waive review."),
            )
            .field("task_id")
            .retryable(false)
            .allowed_next_actions(vec![
                next_action("task.inspect", json!({"task_id": task_id}), "read the report that needs a verdict"),
            ]),
            operation,
            subject,
        ),
        StoreError::InvalidTransition { id, status } => with_context(
            ActionableError::new(
                "task_invalid_transition",
                format!("task {id} cannot be moved to {status} by hand; only a dispatch starts work"),
            )
            .field("task_id")
            .retryable(false)
            .details(json!({"status": status})),
            operation,
            subject,
        ),
        StoreError::SessionAssigned { session, task_id, status } => with_context(
            ActionableError::new(
                "session_already_assigned",
                format!("Session {session} already has unfinished task {task_id} ({status}). For the same outcome, ask its creating desk to extend that checklist. Otherwise choose another session or wait until this task finishes."),
            )
            .field("session")
            .retryable(false)
            .allowed_next_actions(vec![
                next_action("task.inspect", json!({"task_id": task_id}), "inspect the work already assigned to this session"),
            ])
            .details(json!({"session": session, "status": status})),
            operation,
            subject,
        ),
        StoreError::NotRevisable { id, status } => with_context(
            ActionableError::new(
                "task_not_revisable",
                format!("task {id} is {status}; only a done task can be revised"),
            )
            .field("task_id")
            .retryable(false)
            .details(json!({"status": status})),
            operation,
            subject,
        ),
        StoreError::DependencyCycle { from, to } => with_context(
            ActionableError::new(
                "task_dependency_cycle",
                format!("{from} blocking {to} would make a dependency cycle"),
            )
            .field("blocked_by")
            .retryable(false)
            .details(json!({"from": from, "to": to})),
            operation,
            subject,
        ),
        StoreError::NotTerminal(status) => with_context(
            ActionableError::new(
                "task_not_terminal",
                format!("task status must be terminal, got {status}"),
            )
            .field("status")
            .retryable(false),
            operation,
            subject,
        ),
        StoreError::ChecklistConflict(message) => with_context(
            ActionableError::new("task_checklist_conflict", message)
                .field("checklist")
                .retryable(false)
                .allowed_next_actions(vec![
                    simple_action("read_current_checklist", "read the current checklist before retrying the edit"),
                ]),
            operation,
            subject,
        ),
        StoreError::Sqlite(error) => internal_store_error(operation, subject, Some(error.to_string())),
        StoreError::LockPoisoned => internal_store_error(operation, subject, Some("database lock poisoned".into())),
        StoreError::NoParent(path) => internal_store_error(operation, subject, Some(format!("database path has no parent: {}", path.display()))),
        StoreError::HandoffDecode(error) => internal_store_error(operation, subject, Some(format!("handoff record is malformed: {error}"))),
        StoreError::ScalarEncode(error) => internal_store_error(operation, subject, Some(format!("could not encode session state: {error}"))),
        StoreError::AppDecode(error) => internal_store_error(operation, subject, Some(format!("stored record is malformed: {error}"))),
    }
}

pub fn store_tool_error(err: StoreError, operation: &str, subject: Option<Value>) -> ToolError {
    ToolError::actionable(store_error(err, operation, subject))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlite_failures_are_sanitized_but_actionable() {
        let err = store_error(
            StoreError::Sqlite(rusqlite::Error::InvalidQuery),
            "test operation",
            None,
        );
        let json = err.error_json();
        assert_eq!(json["code"], "coordination_store_error");
        assert_eq!(json["retryable"], true);
        assert!(json["correlation_id"].as_str().unwrap().starts_with("err-"));
        assert!(!json["message"].as_str().unwrap().contains("sqlite"));
        assert!(!json["message"].as_str().unwrap().contains("SELECT"));
    }

    #[test]
    fn stale_revisions_carry_corrective_action_and_versions() {
        let err = store_error(
            StoreError::StaleTaskState {
                task_id: "t".into(),
                expected: 2,
                actual: 3,
            },
            "patch",
            None,
        );
        let json = err.error_json();
        assert_eq!(json["code"], "task_stale_revision");
        assert_eq!(json["field"], "expected_version");
        assert_eq!(json["details"]["expected"], 2);
        assert_eq!(json["details"]["actual"], 3);
        assert!(json["allowed_next_actions"].as_array().unwrap().len() >= 2);
    }
}
