//! The pull request list for many folders at once. Each folder's repo is
//! remembered until its git remotes or the gh sign-in change, and the rows for
//! every repo come from one GraphQL request per GitHub host, so opening the
//! list costs one `gh` call once the folders are known instead of six each.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use axum::Json;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use super::github_routes::{PR_ROW_FIELDS, gh, gh_capture, pr_row};
use super::session_routes::resolve_session_dir;

/// A remembered `/github/status` answer, trusted while the folder's remotes
/// and the gh sign-in are unchanged, and for at most this long (permissions
/// and merge settings can change on GitHub's side).
const STATUS_TTL_SECS: i64 = 600;
/// How long "gh is installed and signed in" is trusted for every folder.
const GH_READY_TTL_SECS: i64 = 60;
/// Repos in one GraphQL request. GitHub ends a request after 10 seconds, so a
/// long list is split and the parts are asked for at the same time.
const REPOS_PER_QUERY: usize = 10;
const PAGE: u32 = 25;
const PAGE_MAX: u32 = 100;

static STATUSES: LazyLock<Mutex<HashMap<PathBuf, Remembered>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
type Ready = Option<(i64, Result<(), String>)>;
/// Held while gh is checked, so folders asked for together check it once.
static GH_READY: tokio::sync::Mutex<Ready> = tokio::sync::Mutex::const_new(None);
static LOOKUPS: Semaphore = Semaphore::const_new(16);

#[derive(Clone)]
struct Remembered {
    fingerprint: String,
    at: i64,
    status: Value,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

/// What a folder's status depends on that can change without the daemon
/// noticing: its git remotes (and `gh repo set-default`), and the gh sign-in.
pub(crate) async fn fingerprint(dir: &Path) -> String {
    let remotes = tokio::process::Command::new("git")
        .args(["config", "--get-regexp", r"^remote\."])
        .current_dir(dir)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output();
    let remotes = match tokio::time::timeout(Duration::from_secs(5), remotes).await {
        Ok(Ok(out)) => String::from_utf8_lossy(&out.stdout).to_string(),
        _ => String::new(),
    };
    format!("{remotes}|{}", sign_in_stamp())
}

/// When gh's sign-in last changed: its hosts file's modified time, plus
/// whether a token is set in the environment instead.
fn sign_in_stamp() -> String {
    let dir = std::env::var_os("GH_CONFIG_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("XDG_CONFIG_HOME").map(|d| PathBuf::from(d).join("gh")))
        .or_else(|| {
            if cfg!(windows) {
                std::env::var_os("AppData").map(|d| PathBuf::from(d).join("GitHub CLI"))
            } else {
                std::env::var_os("HOME").map(|d| PathBuf::from(d).join(".config").join("gh"))
            }
        });
    let modified = dir
        .and_then(|d| std::fs::metadata(d.join("hosts.yml")).ok())
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis())
        .unwrap_or_default();
    let env_token =
        std::env::var_os("GH_TOKEN").is_some() || std::env::var_os("GITHUB_TOKEN").is_some();
    format!("{modified}:{env_token}")
}

pub(crate) fn remembered_status(dir: &Path, fingerprint: &str) -> Option<Value> {
    let map = STATUSES.lock().ok()?;
    let r = map.get(dir)?;
    (r.fingerprint == fingerprint && now() - r.at < STATUS_TTL_SECS).then(|| r.status.clone())
}

pub(crate) fn remember_status(dir: &Path, fingerprint: &str, status: &Value) {
    if let Ok(mut map) = STATUSES.lock() {
        map.insert(
            dir.to_path_buf(),
            Remembered {
                fingerprint: fingerprint.to_string(),
                at: now(),
                status: status.clone(),
            },
        );
    }
}

/// gh is installed and signed in: checked once a minute for every folder
/// together, since neither depends on the folder.
pub(crate) async fn gh_ready(dir: &Path) -> Result<(), String> {
    let mut ready = GH_READY.lock().await;
    if let Some((at, result)) = ready.as_ref()
        && now() - at < GH_READY_TTL_SECS
    {
        return result.clone();
    }
    let result = if gh(dir, &["--version"], None).await.is_err() {
        Err("gh is not installed".to_string())
    } else if gh(dir, &["auth", "status"], None).await.is_err() {
        Err("gh is not logged in".to_string())
    } else {
        Ok(())
    };
    *ready = Some((now(), result.clone()));
    result
}

/// The repo a folder belongs to, from memory or one `gh repo view`.
async fn identify(dir: &Path, fingerprint: &str) -> Result<(String, String), String> {
    if let Some(status) = remembered_status(dir, fingerprint) {
        return match (
            status.get("repo").and_then(Value::as_str),
            status.get("url").and_then(Value::as_str),
        ) {
            (Some(repo), Some(url)) if status.get("available") == Some(&Value::Bool(true)) => {
                Ok((repo.to_string(), url.to_string()))
            }
            _ => Err(status
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("not a GitHub repository")
                .to_string()),
        };
    }
    gh_ready(dir).await?;
    let out = gh(dir, &["repo", "view", "--json", "nameWithOwner,url"], None)
        .await
        .map_err(|_| "not a GitHub repository".to_string())?;
    let v: Value = serde_json::from_str(&out).map_err(|_| "not a GitHub repository".to_string())?;
    match (
        v.get("nameWithOwner").and_then(Value::as_str),
        v.get("url").and_then(Value::as_str),
    ) {
        (Some(repo), Some(url)) => Ok((repo.to_string(), url.to_string())),
        _ => Err("not a GitHub repository".to_string()),
    }
}

pub(crate) fn host_of(url: &str) -> String {
    url.split("://")
        .nth(1)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or("github.com")
        .to_ascii_lowercase()
}

#[derive(Deserialize)]
pub(crate) struct BatchReq {
    sessions: Vec<String>,
    /// open (default), mine, review, closed
    filter: Option<String>,
    limit: Option<u32>,
}

struct Wanted {
    session: String,
    dir: PathBuf,
    fingerprint: String,
    repo: String,
    url: String,
}

/// `POST /github/prs/batch`: every folder's pull request rows, in one GraphQL
/// request per GitHub host (split past [REPOS_PER_QUERY] repos). Each repo
/// answers on its own: its status, rows, next-page cursor, or its error.
pub(crate) async fn batch(Json(req): Json<BatchReq>) -> Response {
    let filter = match req.filter.as_deref().unwrap_or("open") {
        f @ ("open" | "closed" | "mine" | "review") => f.to_string(),
        _ => "open".to_string(),
    };
    let first = req.limit.unwrap_or(PAGE).clamp(1, PAGE_MAX);
    let mut sessions = req.sessions;
    sessions.dedup();
    sessions.truncate(100);

    // Which repo each folder is, side by side.
    let found = futures_util::future::join_all(sessions.into_iter().map(|session| async move {
        let _slot = LOOKUPS.acquire().await;
        let dir = match resolve_session_dir(&session) {
            Ok(dir) => dir,
            Err(_) => return Err((session, "no workspace".to_string())),
        };
        let fingerprint = fingerprint(&dir).await;
        match identify(&dir, &fingerprint).await {
            Ok((repo, url)) => Ok(Wanted {
                session,
                dir,
                fingerprint,
                repo,
                url,
            }),
            Err(reason) => {
                remember_status(
                    &dir,
                    &fingerprint,
                    &json!({ "available": false, "reason": reason }),
                );
                Err((session, reason))
            }
        }
    }))
    .await;

    let mut entries: Vec<Value> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    // Folders of a repo already asked for: they get that repo's status, and
    // its rows once, under the first folder.
    let mut also: Vec<(String, String)> = Vec::new();
    let mut by_host: HashMap<String, Vec<Wanted>> = HashMap::new();
    for f in found {
        match f {
            Ok(w) => {
                if seen.insert(w.repo.to_ascii_lowercase()) {
                    by_host.entry(host_of(&w.url)).or_default().push(w);
                } else {
                    also.push((w.session, w.repo.to_ascii_lowercase()));
                }
            }
            Err((session, reason)) => entries.push(
                json!({ "session": session, "status": { "available": false, "reason": reason } }),
            ),
        }
    }

    let mut parts = Vec::new();
    for (host, wanted) in by_host {
        let mut wanted = wanted.into_iter().peekable();
        while wanted.peek().is_some() {
            let chunk: Vec<Wanted> = wanted.by_ref().take(REPOS_PER_QUERY).collect();
            parts.push(ask(host.clone(), chunk, filter.clone(), first));
        }
    }
    let requests = parts.len();
    let mut cost = 0;
    for (answered, part_cost) in futures_util::future::join_all(parts).await {
        cost += part_cost;
        entries.extend(answered);
    }
    for (session, repo) in also {
        let status = entries
            .iter()
            .find(|e| {
                e.pointer("/status/repo")
                    .and_then(Value::as_str)
                    .is_some_and(|r| r.to_ascii_lowercase() == repo)
            })
            .and_then(|e| e.get("status").cloned());
        entries.push(json!({ "session": session, "status": status, "same_repo": true }));
    }
    Json(json!({ "repos": entries, "requests": requests, "cost": cost })).into_response()
}

/// The aliased query for some repos: `r0`, `r1`… hold each repo's settings and,
/// for open and closed, its pull requests; `s0`, `s1`… are each repo's search
/// for mine and review, so each keeps its own cursor for Show more.
pub(crate) fn build_query(repos: usize, filter: &str) -> String {
    let search = matches!(filter, "mine" | "review");
    let states = if filter == "closed" {
        "[CLOSED,MERGED]"
    } else {
        "[OPEN]"
    };
    let mut vars = String::from("$first:Int!");
    let mut body = String::from("viewer{login} rateLimit{cost}");
    for i in 0..repos {
        vars.push_str(&format!(",$o{i}:String!,$n{i}:String!"));
        body.push_str(&format!(
            " r{i}:repository(owner:$o{i},name:$n{i}){{nameWithOwner url viewerPermission mergeCommitAllowed squashMergeAllowed rebaseMergeAllowed autoMergeAllowed deleteBranchOnMerge"
        ));
        if !search {
            body.push_str(&format!(
                " pullRequests(states:{states},first:$first,orderBy:{{field:CREATED_AT,direction:DESC}}){{pageInfo{{hasNextPage endCursor}}nodes{{{PR_ROW_FIELDS}}}}}"
            ));
        }
        body.push('}');
        if search {
            vars.push_str(&format!(",$q{i}:String!"));
            body.push_str(&format!(
                " s{i}:search(query:$q{i},type:ISSUE,first:$first){{pageInfo{{hasNextPage endCursor}}nodes{{...on PullRequest{{{PR_ROW_FIELDS}}}}}}}"
            ));
        }
    }
    format!("query({vars}){{{body}}}")
}

pub(crate) fn search_clause(repo: &str, filter: &str) -> String {
    let who = if filter == "mine" {
        "author:@me"
    } else {
        "review-requested:@me"
    };
    format!("repo:{repo} is:pr is:open {who} sort:created-desc")
}

async fn ask(host: String, wanted: Vec<Wanted>, filter: String, first: u32) -> (Vec<Value>, i64) {
    let query = format!("query={}", build_query(wanted.len(), &filter));
    let mut owned: Vec<String> = vec![
        "api".into(),
        "graphql".into(),
        "--hostname".into(),
        host,
        "-F".into(),
        format!("first={first}"),
    ];
    for (i, w) in wanted.iter().enumerate() {
        let (owner, name) = w.repo.split_once('/').unwrap_or((&w.repo, ""));
        owned.extend([
            "-f".into(),
            format!("o{i}={owner}"),
            "-f".into(),
            format!("n{i}={name}"),
        ]);
        if matches!(filter.as_str(), "mine" | "review") {
            owned.extend([
                "-f".into(),
                format!("q{i}={}", search_clause(&w.repo, &filter)),
            ]);
        }
    }
    owned.extend(["-f".into(), query]);
    let args: Vec<&str> = owned.iter().map(String::as_str).collect();
    let (stdout, stderr) = gh_capture(&wanted[0].dir, &args).await;
    let answer: Value = serde_json::from_str(&stdout).unwrap_or(Value::Null);
    let failed = if stderr.trim().is_empty() {
        "GitHub didn't answer".to_string()
    } else {
        stderr.trim().to_string()
    };
    read_answer(&answer, &wanted, &filter, &failed)
}

/// Each repo's part of the answer. GitHub answers what it can and lists the
/// rest under `errors` with the alias it failed on, so one repo that can't be
/// read leaves the others standing.
fn read_answer(answer: &Value, wanted: &[Wanted], filter: &str, failed: &str) -> (Vec<Value>, i64) {
    let data = answer.get("data");
    let viewer = data
        .and_then(|d| d.pointer("/viewer/login"))
        .cloned()
        .unwrap_or(Value::String(String::new()));
    let cost = data
        .and_then(|d| d.pointer("/rateLimit/cost"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let mut errors: HashMap<String, String> = HashMap::new();
    for e in answer
        .get("errors")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let message = e
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("GitHub couldn't read this repository");
        match e.pointer("/path/0").and_then(Value::as_str) {
            Some(alias) => {
                errors
                    .entry(alias.to_string())
                    .or_insert_with(|| message.to_string());
            }
            None => {
                errors
                    .entry("*".into())
                    .or_insert_with(|| message.to_string());
            }
        }
    }
    let search = matches!(filter, "mine" | "review");
    let entries = wanted
        .iter()
        .enumerate()
        .map(|(i, w)| {
            let repo = data.and_then(|d| d.get(format!("r{i}"))).filter(|r| !r.is_null());
            let page = if search {
                data.and_then(|d| d.get(format!("s{i}"))).filter(|s| !s.is_null())
            } else {
                repo.and_then(|r| r.get("pullRequests"))
            };
            let status = repo.map(|r| status_from(r, &viewer));
            if let Some(status) = &status {
                remember_status(&w.dir, &w.fingerprint, status);
            }
            let error = (|| {
                for alias in [format!("r{i}"), format!("s{i}")] {
                    if let Some(e) = errors.get(&alias) {
                        return Some(e.clone());
                    }
                }
                (page.is_none()).then(|| errors.get("*").cloned().unwrap_or_else(|| failed.to_string()))
            })();
            let (prs, next) = page.map(read_page).unwrap_or_default();
            json!({
                "session": w.session,
                "status": status.unwrap_or_else(|| json!({ "available": true, "repo": w.repo, "url": w.url, "viewer": viewer })),
                "prs": if page.is_some() { Value::Array(prs) } else { Value::Null },
                "next_cursor": next,
                "error": if page.is_some() { Value::Null } else { error.map(Value::String).unwrap_or(Value::Null) },
            })
        })
        .collect();
    (entries, cost)
}

/// A repository's settings in the shape `/github/status` gives.
fn status_from(repo: &Value, viewer: &Value) -> Value {
    let allowed = |key: &str| repo.get(key).and_then(Value::as_bool).unwrap_or(true);
    json!({
        "available": true,
        "repo": repo.get("nameWithOwner"),
        "url": repo.get("url"),
        "permission": repo.get("viewerPermission"),
        "viewer": viewer,
        "merge_methods": {
            "merge": allowed("mergeCommitAllowed"),
            "squash": allowed("squashMergeAllowed"),
            "rebase": allowed("rebaseMergeAllowed"),
        },
        "auto_merge": repo.get("autoMergeAllowed").and_then(Value::as_bool).unwrap_or(false),
        "delete_branch_on_merge": repo.get("deleteBranchOnMerge").and_then(Value::as_bool).unwrap_or(false),
    })
}

fn read_page(page: &Value) -> (Vec<Value>, Option<Value>) {
    let prs = page
        .get("nodes")
        .and_then(Value::as_array)
        .map(|nodes| {
            nodes
                .iter()
                .filter(|n| n.get("number").is_some())
                .map(pr_row)
                .collect()
        })
        .unwrap_or_default();
    let next = page
        .pointer("/pageInfo/hasNextPage")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        .then(|| page.pointer("/pageInfo/endCursor").cloned())
        .flatten();
    (prs, next)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wanted(n: usize) -> Vec<Wanted> {
        (0..n)
            .map(|i| Wanted {
                session: format!("s{i}"),
                dir: PathBuf::from(format!("/nowhere/batch-test-{i}")),
                fingerprint: "fp".into(),
                repo: format!("o/r{i}"),
                url: format!("https://github.com/o/r{i}"),
            })
            .collect()
    }

    #[test]
    fn query_has_one_part_per_repo_and_a_search_for_mine() {
        let open = build_query(3, "open");
        assert_eq!(open.matches(":repository(").count(), 3);
        assert!(open.contains("$o2:String!,$n2:String!"));
        assert!(open.contains("pullRequests(states:[OPEN]"));
        assert!(!open.contains("search("));
        let closed = build_query(1, "closed");
        assert!(closed.contains("[CLOSED,MERGED]"));
        let mine = build_query(2, "mine");
        assert_eq!(mine.matches(":search(").count(), 2);
        assert!(!mine.contains("pullRequests("));
        assert!(mine.contains("$q1:String!"));
        assert_eq!(
            search_clause("o/a", "review"),
            "repo:o/a is:pr is:open review-requested:@me sort:created-desc"
        );
        assert_eq!(host_of("https://GHE.example.com/o/a"), "ghe.example.com");
    }

    #[test]
    fn one_repo_that_fails_leaves_the_others_standing() {
        let row = json!({ "number": 7, "title": "T", "reviewRequests": { "nodes": [] }, "commits": { "nodes": [] } });
        let answer = json!({
            "data": {
                "viewer": { "login": "me" },
                "rateLimit": { "cost": 3 },
                "r0": { "nameWithOwner": "o/r0", "url": "https://github.com/o/r0", "viewerPermission": "WRITE",
                        "squashMergeAllowed": false,
                        "pullRequests": { "pageInfo": { "hasNextPage": true, "endCursor": "c1" }, "nodes": [row] } },
                "r1": null
            },
            "errors": [{ "path": ["r1"], "message": "Could not resolve to a Repository with the name 'o/r1'." }]
        });
        let (entries, cost) = read_answer(&answer, &wanted(2), "open", "");
        assert_eq!(cost, 3);
        assert_eq!(entries[0]["prs"][0]["number"], 7);
        assert_eq!(entries[0]["next_cursor"], "c1");
        assert_eq!(entries[0]["status"]["viewer"], "me");
        assert_eq!(entries[0]["status"]["merge_methods"]["squash"], false);
        assert!(entries[0]["error"].is_null());
        assert!(entries[1]["prs"].is_null());
        assert!(
            entries[1]["error"]
                .as_str()
                .unwrap()
                .contains("Could not resolve")
        );
    }

    #[test]
    fn a_failed_request_gives_every_repo_the_reason() {
        let (entries, _) = read_answer(&Value::Null, &wanted(2), "mine", "gh timed out");
        assert!(
            entries
                .iter()
                .all(|e| e["error"] == "gh timed out" && e["prs"].is_null())
        );
        let (entries, _) = read_answer(
            &json!({ "data": { "s0": { "nodes": [], "pageInfo": { "hasNextPage": false } } } }),
            &wanted(1),
            "mine",
            "",
        );
        assert_eq!(entries[0]["prs"], json!([]));
        assert!(entries[0]["error"].is_null());
    }

    #[test]
    fn a_remembered_status_holds_until_the_folder_changes() {
        let dir = PathBuf::from("/nowhere/remembered");
        remember_status(&dir, "a", &json!({ "available": true, "repo": "o/x" }));
        assert!(remembered_status(&dir, "a").is_some());
        assert!(
            remembered_status(&dir, "b").is_none(),
            "a new remote or sign-in asks again"
        );
        if let Ok(mut map) = STATUSES.lock()
            && let Some(r) = map.get_mut(&dir)
        {
            r.at -= STATUS_TTL_SECS;
        }
        assert!(remembered_status(&dir, "a").is_none(), "and so does age");
    }
}
