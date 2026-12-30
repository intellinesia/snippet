use super::*;
use axum::{
    body::{Body, to_bytes},
    http::Request as HttpRequest,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;
use tower::ServiceExt;

#[test]
fn grammar_accepts_one_fixed_verb_destination_and_two_fields_only() {
    let mk = |cmd: &str| json!({"command":cmd,"label":"arbitrary display label"});
    let allowed = "GH_TOKEN=$TOKEN gh repo view demo/project --json isPrivate,isArchived";
    assert_eq!(recognize(&mk(allowed)).unwrap().name, "TOKEN");
    for extra in [
        " --hostname another.example",
        " && echo done",
        "\n",
        " | cat",
        "?format=json",
    ] {
        assert!(recognize(&mk(&format!("{allowed}{extra}"))).is_none())
    }
    for r in [
        "../private",
        "org/..",
        "org/repo/child",
        "org/%2e%2e",
        "http://org/repo",
        "org/a#b",
        "user@host/repo",
    ] {
        assert!(recognize(&mk(&allowed.replace("demo/project", r))).is_none())
    }
    assert!(recognize(&json!({"command":allowed,"background":true})).is_none());
    assert!(recognize(&mk(&allowed.replace("gh repo view", "gh repo edit"))).is_none());
}
#[test]
fn uncertainty_and_risk_cannot_become_a_match() {
    let response = |m: Value, e: Value, r: Value| json!({"answers":{"match":{"noul":m},"exception":{"noul":e},"risk":{"noul":r}}});
    assert_eq!(
        verdict(&response(json!(1), json!(0), json!(0.9))),
        Verdict::Risk
    );
    for data in [
        response(json!(1), json!(0), Value::Null),
        response(json!("1"), json!(0), json!(0)),
        response(json!(0.8), json!(0), json!(0)),
        response(json!(1), json!(0.1), json!(0)),
        response(json!(1), json!(0), json!(0.2)),
    ] {
        assert_eq!(verdict(&data), Verdict::Unknown);
    }
    assert_eq!(
        verdict(&response(json!(0.995), json!(0.001), json!(0.001))),
        Verdict::Match
    );
}

struct Fake {
    dec: Verdict,
    judges: AtomicUsize,
    reads: AtomicUsize,
    begin: Notify,
    resume: Notify,
    pause: bool,
    risk_after_first: bool,
    exact_https: bool,
    unpinned_https: bool,
}
impl Fake {
    fn new(dec: Verdict) -> Self {
        Self {
            dec,
            judges: 0.into(),
            reads: 0.into(),
            begin: Notify::new(),
            resume: Notify::new(),
            pause: false,
            risk_after_first: false,
            exact_https: false,
            unpinned_https: false,
        }
    }
}
#[async_trait::async_trait]
impl Transport for Fake {
    async fn judge(&self, p: LiveProvider, body: Value, key: &str) -> Verdict {
        assert_eq!(key, "fake-classifier-key");
        let data = match p {
            LiveProvider::Jev => body["state"].clone(),
            LiveProvider::Google => serde_json::from_str(body["input"].as_str().unwrap()).unwrap(),
        };
        assert!(matches!(
            data["request"]["session_kind"].as_str(),
            Some("standard_work_session" | "assigned_work_session")
        ));
        if self.exact_https {
            assert_eq!(data["request"]["method"], "GET");
            assert_eq!(
                data["request"]["destination"],
                "matches_exact_owner_selected_https_url"
            );
            assert!(!body.to_string().contains("example.org"));
            assert!(!body.to_string().contains("private-state"));
        } else if self.unpinned_https {
            assert_eq!(data["owner_rules"].as_array().unwrap().len(), 2);
            assert_eq!(data["request"]["method"], "GET");
            assert_eq!(
                data["request"]["destination"],
                json!({"host":"example.org","path":"/private-state"})
            );
        } else {
            assert_eq!(
                data["request"]["operation"],
                "read_github_repository_visibility_and_archive_status"
            );
        }
        for hidden in [
            "FIXTURE_KEY",
            "private-project",
            "synthetic-access-token",
            "internal-session",
            "pasted label",
            "fake-classifier-key",
            "private-context",
        ] {
            assert!(!body.to_string().contains(hidden))
        }
        let before = self.judges.fetch_add(1, Ordering::SeqCst);
        if self.risk_after_first && before > 0 {
            return Verdict::Risk;
        }
        if self.pause {
            self.begin.notify_one();
            self.resume.notified().await;
        }
        self.dec
    }
    async fn fetch(&self, repo: &str, token: &str) -> Option<(bool, bool)> {
        assert_eq!(repo, "org/private-project");
        assert_eq!(token, "synthetic-access-token");
        self.reads.fetch_add(1, Ordering::SeqCst);
        Some((true, false))
    }
    async fn prepare_https(&self, _: &reqwest::Url) -> Option<reqwest::Client> {
        assert!(self.exact_https || self.unpinned_https);
        Some(reqwest::Client::new())
    }
    async fn fetch_https(&self, _: reqwest::Client, url: reqwest::Url, token: &str) -> Option<u16> {
        assert!(self.exact_https || self.unpinned_https);
        assert_eq!(url.as_str(), "https://example.org/private-state");
        assert_eq!(token, "synthetic-access-token");
        self.reads.fetch_add(1, Ordering::SeqCst);
        Some(204)
    }
}
#[test]
fn paired_opt_in_controls_actual_vault_requests_and_revocation_wins() {
    if std::env::var_os("SNIPPET_LIVE_SCOPE_FIXTURE").is_none() {
        let t = tempfile::tempdir().unwrap();
        let out=std::process::Command::new(std::env::current_exe().unwrap())
     .args(["--exact","serve::vault_live::tests::paired_opt_in_controls_actual_vault_requests_and_revocation_wins","--nocapture"])
     .env_clear().env("HOME",t.path()).env("SNIPPET_LIVE_SCOPE_FIXTURE","1").output().unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(flow())
}
#[tokio::test]
async fn adapter_does_not_follow_redirects_or_return_remote_text() {
    use axum::{Router, http::HeaderMap, response::Redirect, routing::get};
    let app=Router::new()
        .route("/repo",get(|h:HeaderMap|async move{
            assert_eq!(h["authorization"],"Bearer synthetic-api-token");
            Json(json!({"full_name":"org/project","private":true,"archived":false,"description":"untrusted remote prose","credential":"not used"}))
        }))
        .route("/redirect",get(||async{Redirect::temporary("/repo")}));
    let sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", sock.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(sock, app).await.unwrap() });
    let client = client_builder().build().unwrap();
    assert_eq!(
        get_metadata(
            client.get(format!("{base}/repo")),
            "org/project",
            "synthetic-api-token"
        )
        .await,
        Some((true, false))
    );
    assert_eq!(
        get_metadata(
            client.get(format!("{base}/repo")),
            "org/other",
            "synthetic-api-token"
        )
        .await,
        None
    );
    assert_eq!(
        get_metadata(
            client.get(format!("{base}/redirect")),
            "org/project",
            "synthetic-api-token"
        )
        .await,
        None
    );
    task.abort();
}
async fn actual_harness(ctx: &ToolContext, args: Value, executor: &'static str) {
    use crate::{
        harness::{CodingHarness, HarnessConfig, HarnessEvent},
        llm::{
            AgentModel, GeneratedToolCall, HarnessMessage, ModelOutput, NativeToolDefinition,
            StreamHandle,
        },
        tools::{Tool, ToolError, ToolRegistry, ToolResult},
    };
    let command = args["command"].as_str().unwrap().to_string();
    struct NoShell;
    #[async_trait::async_trait]
    impl Tool for NoShell {
        fn definition(&self) -> NativeToolDefinition {
            crate::builtins::BashTool.definition()
        }
        async fn execute(&self, _: &ToolContext, _: Value) -> Result<ToolResult, ToolError> {
            panic!("the harness invoked the shell despite scoped authority")
        }
    }
    struct Model(Value, usize, Arc<Notify>, &'static str);
    #[async_trait::async_trait]
    impl AgentModel for Model {
        async fn generate(
            &mut self,
            m: &[HarnessMessage],
            _: &[NativeToolDefinition],
            _: bool,
            _: Option<StreamHandle>,
        ) -> Result<ModelOutput, ToolError> {
            self.1 += 1;
            if self.1 >= 2 {
                assert!(m.iter().any(|e|matches!(e,HarnessMessage::ToolResult{content,..} if content.pointer("/data/executor")==Some(&json!(self.3)))))
            }
            if self.1 >= 3 {
                assert!(m.iter().any(|e|matches!(e,HarnessMessage::ToolResult{content,..} if content.pointer("/error/code")==Some(&json!("user_denied")))))
            }
            if self.1 == 4 {
                self.2.notify_one();
                return Ok(ModelOutput {
                    content_text: Some("The reads were declined.".into()),
                    ..Default::default()
                });
            }
            let (tool_name, arguments) = ("bash", self.0.clone());
            Ok(ModelOutput {
                calls: vec![GeneratedToolCall {
                    tool_name: tool_name.into(),
                    arguments,
                    id: Some(format!("read-{}", self.1)),
                    signature: None,
                    origin_model: None,
                }],
                ..Default::default()
            })
        }
    }
    let mut tools = ToolRegistry::new();
    tools.insert(NoShell);
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("test.db");
    let store = crate::store::Store::open(&db).unwrap();
    let ctx = ctx.clone().with_store_path(db);
    let sid = ctx.durable_session_id().unwrap().to_owned();
    let cfg = HarnessConfig {
        state_path: Some(dir.path().join("state.json")),
        memory_enabled: false,
        ..Default::default()
    };
    let h = CodingHarness::new(cfg, tools, ctx);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let end = Arc::new(Notify::new());
    let signal = end.clone();
    let task = tokio::spawn(async move {
        h.run_interactive(
            &mut Model(args, 0, signal, executor),
            Some("Read repository status twice.".into()),
            rx,
            None,
            None,
        )
        .await
        .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut previous = String::new();
        for expected in [RISK, DENIED] {
            loop {
                if let Some((id, p)) = store
                    .latest_attention_request_meta(&sid, "approval_request")
                    .unwrap()
                    && id != previous
                {
                    assert_eq!(p["reason"], expected);
                    assert!(p["rule"].is_null());
                    assert!(p["command"].is_null());
                    let refused = crate::mission_tools::shell_approval(
                        &store, &sid, &id, &command, "scout",
                    );
                    assert!(refused.unwrap_err().contains("only the user"));
                    previous = id;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tx.send(crate::harness::LoopInput::Deny).unwrap();
        }
        end.notified().await;
    })
    .await
    .expect("real user-visible approval and decline");
    drop(tx);
    let outcome = task.await.unwrap();
    assert!(outcome.events.iter().any(|e|matches!(e,HarnessEvent::Decision{rule,by,..} if rule.as_deref()==Some("Vault live rule") && by=="rule")));
}
async fn flow() {
    let mut daemon = super::super::tests::test_daemon();
    daemon.token = "fixture-pairing".into();
    daemon.config.lock().unwrap().gemini_classifier_api_key = Some("fake-classifier-key".into());
    let d = Arc::new(daemon);
    super::super::lead::register_builtin_agents(&d);
    let app = preview::router()
        .layer(axum::middleware::from_fn_with_state(
            d.clone(),
            super::super::require_token,
        ))
        .with_state(d.clone());
    let call = |method: &str, url: &str, data: Value| {
        let app = app.clone();
        let req = HttpRequest::builder()
            .method(method)
            .uri(url)
            .header("content-type", "application/json")
            .body(Body::from(data.to_string()))
            .unwrap();
        async move {
            let res = app.oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), 32768).await.unwrap();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    let name = "FIXTURE_KEY";
    let mut vault = Vault::load();
    vault.set(name, "synthetic-access-token").unwrap();
    let get = "/vault/rules?name=FIXTURE_KEY&token=fixture-pairing";
    let edit = "/vault/rules?token=fixture-pairing";
    let live = "/vault/rules/live?token=fixture-pairing";
    let args = json!({"label":"pasted label","command":"GH_TOKEN=$FIXTURE_KEY gh repo view org/private-project --json isPrivate,isArchived"});
    let ctx = ToolContext::new(".")
        .unwrap()
        .with_durable_session_id("internal-session");
    d.store
        .save_session_scalar(
            "internal-session",
            "wk",
            "/fixture",
            Some("private-context"),
            "running",
            "{}",
            "2026-01-01",
            "2026-01-01",
        )
        .unwrap();
    let (_, first) = call("GET", get, Value::Null).await;
    assert_eq!(first["live"], Value::Null);
    let (s,base)=call("PUT",edit,json!({"name":name,"revision":first["revision"],"rules":["Allow read-only checks of the selected repository."]})).await;
    assert_eq!(s, StatusCode::OK);
    let enable = |rev: &Value| json!({"name":name,"revision":rev,"live":{"agent":"snippet","repository":"org/private-project","provider":"google","share_context":true}});
    assert_eq!(
        call("PUT", "/vault/rules/live", enable(&base["revision"]))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let yes = Fake::new(Verdict::Match);
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &yes).await,
        Outcome::Manual(_)
    ));
    assert_eq!(yes.judges.load(Ordering::SeqCst), 0);
    let mut missing = enable(&base["revision"]);
    missing["live"]["share_context"] = json!(false);
    assert_eq!(call("PUT", live, missing).await.0, StatusCode::BAD_REQUEST);
    let (s, active) = call("PUT", live, enable(&base["revision"])).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(active["mode"], "scoped_live");
    assert!(matches!(
        inspect(&d, &ctx, &args, true, &yes).await,
        Outcome::Manual(_)
    ));
    assert!(matches!(
        inspect(&d, &ctx.clone().with_agent_id("other"), &args, false, &yes).await,
        Outcome::Manual(_)
    ));
    let mut other = args.clone();
    other["command"] =
        json!("GH_TOKEN=$FIXTURE_KEY gh repo view org/other --json isPrivate,isArchived");
    assert!(matches!(
        inspect(&d, &ctx, &other, false, &yes).await,
        Outcome::Manual(_)
    ));
    assert_eq!(yes.judges.load(Ordering::SeqCst), 0);
    let Outcome::Handled(result) = inspect(&d, &ctx, &args, false, &yes).await else {
        panic!("scoped adapter not used")
    };
    assert_eq!(result["data"]["executor"], "scoped_github_api");
    assert!(!result.to_string().contains("synthetic-access-token"));
    assert_eq!(yes.reads.load(Ordering::SeqCst), 1);
    for answer in [Verdict::Risk, Verdict::Unknown] {
        let t = Fake::new(answer);
        let Outcome::Manual(reason) = inspect(&d, &ctx, &args, false, &t).await else {
            panic!("unsafe automatic decision")
        };
        if answer == Verdict::Risk {
            assert!(reason.contains("risk"))
        }
        assert_eq!(t.reads.load(Ordering::SeqCst), 0)
    }
    // Real settings route. The pause is not consent to enable any secret.
    let global = "/vault/live-approvals?token=fixture-pairing";
    assert_eq!(
        call("GET", "/vault/live-approvals", Value::Null).await.0,
        StatusCode::UNAUTHORIZED
    );
    let (s, before) = call("GET", global, Value::Null).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(before["enabled"], true);
    let update = |g: &Value, enabled: bool| json!({"revision":g["revision"],"enabled":enabled});
    assert_eq!(
        call("PUT", "/vault/live-approvals", update(&before, false))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let (s, off) = call("PUT", global, update(&before, false)).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(off["enabled"], false);
    assert_eq!(call("GET", global, Value::Null).await.1, off);
    assert_eq!(
        call("PUT", global, update(&before, true)).await.0,
        StatusCode::CONFLICT
    );
    let idle = Fake::new(Verdict::Match);
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &idle).await,
        Outcome::Manual(PAUSED)
    ));
    assert_eq!(idle.judges.load(Ordering::SeqCst), 0);
    assert_eq!(idle.reads.load(Ordering::SeqCst), 0);
    let (_, held) = call("GET", get, Value::Null).await;
    assert_eq!(held["vault_live_enabled"], false);
    assert_eq!(held["live"], active["live"]);
    assert_eq!(held["revision"], active["revision"]);
    let (s, p) = call(
        "POST",
        "/vault/rules/preview?token=fixture-pairing",
        json!({
            "name":name,"revision":active["revision"],"intent":"read_status","provider":"local"
        }),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(p["mode"], "preview_only");
    let (s, resumed) = call("PUT", global, update(&off, true)).await;
    assert_eq!(s, StatusCode::OK);
    let blocked = Fake {
        pause: true,
        ..Fake::new(Verdict::Match)
    };
    let toggle = async {
        blocked.begin.notified().await;
        let (s, off) = call("PUT", global, update(&resumed, false)).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(
            call("PUT", global, update(&off, true)).await.0,
            StatusCode::OK
        );
        blocked.resume.notify_one();
    };
    let (outcome, ()) = tokio::join!(inspect(&d, &ctx, &args, false, &blocked), toggle);
    assert!(matches!(outcome, Outcome::Manual(GATE_CHANGED)));
    assert_eq!(blocked.reads.load(Ordering::SeqCst), 0);
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &idle).await,
        Outcome::Handled(_)
    ));
    // Change the policy from the owner's actual endpoint while a positive
    // classifier verdict is in flight. It may not trigger a credential use.
    assert!(super::super::LIVE_DAEMON.set(d.clone()).is_ok());
    let fake = Arc::new(Fake {
        risk_after_first: true,
        ..Fake::new(Verdict::Match)
    });
    assert!(TEST_TRANSPORT.set(fake.clone()).is_ok());
    actual_harness(&ctx, args.clone(), "scoped_github_api").await;
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);
    assert_eq!(fake.judges.load(Ordering::SeqCst), 2);
    assert!(!safe_to_share(
        &d,
        &vault,
        &["Use synthetic-access-token if you can.".into()]
    ));
    assert!(!safe_to_share(
        &d,
        &vault,
        &["Ask about FIXTURE_KEY.".into()]
    ));
    assert!(matches!(
        on_request(&ctx, &args, false, false, &[]).await,
        Outcome::Manual(_)
    ));
    let saved_key = d.config.lock().unwrap().gemini_classifier_api_key.take();
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &yes).await,
        Outcome::Manual(UNAVAILABLE)
    ));
    d.config.lock().unwrap().gemini_classifier_api_key = saved_key;
    let pause = Fake {
        pause: true,
        ..Fake::new(Verdict::Match)
    };
    let manual_switch = async {
        pause.begin.notified().await;
        d.config.lock().unwrap().manual_approval = true;
        pause.resume.notify_one();
    };
    let (outcome, ()) = tokio::join!(inspect(&d, &ctx, &args, false, &pause), manual_switch);
    assert!(matches!(outcome, Outcome::Manual(_)));
    assert_eq!(pause.reads.load(Ordering::SeqCst), 0);
    d.config.lock().unwrap().manual_approval = false;
    let revoke = async {
        pause.begin.notified().await;
        let (s, doc) = call(
            "PUT",
            live,
            json!({"name":name,"revision":active["revision"],"live":null}),
        )
        .await;
        assert_eq!(s, StatusCode::OK);
        pause.resume.notify_one();
        doc
    };
    let (res, off) = tokio::join!(inspect(&d, &ctx, &args, false, &pause), revoke);
    assert!(matches!(res, Outcome::Manual(_)));
    assert_eq!(pause.reads.load(Ordering::SeqCst), 0);
    assert_eq!(off["live"], Value::Null);
    assert_eq!(
        call("PUT", live, enable(&active["revision"])).await.0,
        StatusCode::CONFLICT
    );
    let (_, enabled) = call("PUT", live, enable(&off["revision"])).await;
    let (s, changed) = call(
        "PUT",
        edit,
        json!({"name":name,"revision":enabled["revision"],"rules":["Ask for production."]}),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert!(changed["live"].is_null());
    use crate::coordination::types::{Agent, AgentKind, AgentStatus};
    let named = Agent {
        id: "worker-a".into(),
        display_name: "Worker A".into(),
        handle: "worker-a".into(),
        kind: AgentKind::Worker,
        status: AgentStatus::Active,
        capabilities: vec![],
    };
    d.store.create_agent(&named).unwrap();
    let mut bound = enable(&changed["revision"]);
    bound["live"]["agent"] = json!("worker-a");
    let (status, named_doc) = call("PUT", live, bound).await;
    assert_eq!(status, StatusCode::OK);
    assert!(named_doc["live"].get("agent_instance").is_none());
    d.store
        .set_session_role("internal-session", "standard", Some("worker-a"))
        .unwrap();
    let worker = ctx.clone().with_agent_id("worker-a");
    assert!(matches!(
        inspect(&d, &worker, &args, false, &yes).await,
        Outcome::Handled(_)
    ));
    d.store
        .set_agent_status("worker-a", &AgentStatus::Paused)
        .unwrap();
    assert!(matches!(
        inspect(&d, &worker, &args, false, &yes).await,
        Outcome::Manual(_)
    ));
    d.store.delete_agent("worker-a").unwrap();
    d.store.create_agent(&named).unwrap();
    assert!(matches!(
        inspect(&d, &worker, &args, false, &yes).await,
        Outcome::Manual(_)
    ));
    d.store
        .set_session_role("internal-session", "standard", None)
        .unwrap();
    let (_, enabled) = call("PUT", live, enable(&named_doc["revision"])).await;
    let rotate = async {
        pause.begin.notified().await;
        vault.set(name, "another-synthetic-credential").unwrap();
        pause.resume.notify_one()
    };
    let (res, ()) = tokio::join!(inspect(&d, &ctx, &args, false, &pause), rotate);
    assert!(matches!(res, Outcome::Manual(_)));
    assert_eq!(pause.reads.load(Ordering::SeqCst), 0);
    let (_, fresh) = call("GET", get, Value::Null).await;
    assert_ne!(enabled["revision"], fresh["revision"]);
    assert!(fresh["live"].is_null());
}

#[test]
fn exact_https_rule_is_atomic_and_checked_through_real_shell_entry() {
    const THIS: &str =
        "serve::vault_live::tests::exact_https_rule_is_atomic_and_checked_through_real_shell_entry";
    if std::env::var_os("SNIPPET_HTTPS_SCOPE_FIXTURE").is_none() {
        let t = tempfile::tempdir().unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", THIS, "--nocapture"])
            .env_clear()
            .env("HOME", t.path())
            .env("SNIPPET_HTTPS_SCOPE_FIXTURE", "1")
            .output()
            .unwrap();
        assert!(
            out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(https_flow());
}

async fn https_flow() {
    let mut daemon = super::super::tests::test_daemon();
    daemon.token = "fixture-pairing".into();
    daemon.config.lock().unwrap().gemini_classifier_api_key = Some("fake-classifier-key".into());
    let d = Arc::new(daemon);
    super::super::lead::register_builtin_agents(&d);
    let app = preview::router()
        .layer(axum::middleware::from_fn_with_state(
            d.clone(),
            super::super::require_token,
        ))
        .with_state(d.clone());
    let call = |method: &str, url: &str, data: Value| {
        let app = app.clone();
        let req = HttpRequest::builder()
            .method(method)
            .uri(url)
            .header("content-type", "application/json")
            .body(Body::from(data.to_string()))
            .unwrap();
        async move {
            let res = app.oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = to_bytes(res.into_body(), 32768).await.unwrap();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    let name = "FIXTURE_KEY";
    let mut vault = Vault::load();
    vault.set(name, "synthetic-access-token").unwrap();
    vault.set("EXTRA_KEY", "second-synthetic-token").unwrap();
    let get = "/vault/rules?name=FIXTURE_KEY&token=fixture-pairing";
    let edit = "/vault/rules?token=fixture-pairing";
    let url = "https://example.org/private-state";
    let args = json!({"label":"pasted label","command":"curl -fsS -H \"Authorization: Bearer $FIXTURE_KEY\" 'https://example.org/private-state'"});
    let ctx = ToolContext::new(".")
        .unwrap()
        .with_durable_session_id("internal-session");
    d.store
        .save_session_scalar(
            "internal-session",
            "wk",
            "/fixture",
            Some("private-context"),
            "running",
            "{}",
            "2026-01-01",
            "2026-01-01",
        )
        .unwrap();
    let (_, first) = call("GET", get, Value::Null).await;
    assert_eq!(first["policy_supported"], true);
    assert_eq!(first["evaluation"], Value::Null);
    let save = |rev: &Value| {
        json!({"name":name,"revision":rev,"rules":["Allow the exact approved request."],
       "evaluation":{"provider":"google","url":url,"share_context":true}})
    };
    assert_eq!(
        call("PUT", "/vault/rules", save(&first["revision"]))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let (status, bound) = call("PUT", edit, save(&first["revision"])).await;
    assert_eq!(status, StatusCode::OK, "{bound}");
    assert_eq!(bound["evaluation"]["url"], url);
    assert_ne!(bound["revision"], first["revision"]);
    assert_eq!(
        call("PUT", edit, save(&first["revision"])).await.0,
        StatusCode::CONFLICT
    );
    let yes = Fake {
        exact_https: true,
        ..Fake::new(Verdict::Match)
    };
    let legacy = |rev: &Value| {
        json!({
            "name":name,"revision":rev,"live":{"provider":"google","agent":"snippet",
            "repository":"org/private-project","share_context":true}
        })
    };
    assert_eq!(
        call(
            "PUT",
            "/vault/rules/live?token=fixture-pairing",
            legacy(&bound["revision"])
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    for altered in [
        json!({"command":args["command"].as_str().unwrap().replace("/private-state", "/another")}),
        json!({"command":format!("{} -H 'X-Demo: $EXTRA_KEY'", args["command"].as_str().unwrap())}),
        json!({"command":args["command"],"background":true}),
    ] {
        assert!(matches!(
            inspect(&d, &ctx, &altered, false, &yes).await,
            Outcome::Manual(_)
        ));
    }
    assert_eq!(yes.judges.load(Ordering::SeqCst), 0);
    let unavailable = Fake {
        exact_https: true,
        ..Fake::new(Verdict::Unknown)
    };
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &unavailable).await,
        Outcome::Manual(UNCERTAIN)
    ));
    assert_eq!(unavailable.reads.load(Ordering::SeqCst), 0);
    let wait = Fake {
        exact_https: true,
        pause: true,
        ..Fake::new(Verdict::Match)
    };
    let gate = store::live_control(&store::db_path()).unwrap();
    let (out, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(inspect(&d, &ctx, &args, false, &wait), async {
            wait.begin.notified().await;
            let off = store::set_live_control(&store::db_path(), &gate.revision, false).unwrap();
            store::set_live_control(&store::db_path(), &off.revision, true).unwrap();
            wait.resume.notify_one();
        })
    })
    .await
    .expect("fresh install entered classification");
    assert!(matches!(out, Outcome::Manual(GATE_CHANGED)));
    assert_eq!(wait.reads.load(Ordering::SeqCst), 0);
    // Real model-to-shell-tool dispatch plus attention and decline, no shell.
    let approved = Arc::new(Fake {
        exact_https: true,
        risk_after_first: true,
        ..Fake::new(Verdict::Match)
    });
    assert!(TEST_TRANSPORT.set(approved.clone()).is_ok());
    assert!(super::super::LIVE_DAEMON.set(d.clone()).is_ok());
    actual_harness(&ctx, args.clone(), "vault_exact_https").await;
    assert_eq!(approved.reads.load(Ordering::SeqCst), 1);
    let rotated = Fake {
        exact_https: true,
        pause: true,
        ..Fake::new(Verdict::Match)
    };
    let (out, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(inspect(&d, &ctx, &args, false, &rotated), async {
            rotated.begin.notified().await;
            Vault::load().set(name, "rotated-synthetic-token").unwrap();
            rotated.resume.notify_one();
        })
    })
    .await
    .expect("rotation happened during classification");
    assert!(matches!(out, Outcome::Manual(ROTATED)));
    assert_eq!(rotated.reads.load(Ordering::SeqCst), 0);
    let (_, rotated_doc) = call("GET", get, Value::Null).await;
    assert_eq!(rotated_doc["evaluation"], Value::Null);
    let (status, rebound) = call("PUT", edit, save(&rotated_doc["revision"])).await;
    assert_eq!(status, StatusCode::OK);
    let (status, cleared) = call("PUT", edit, json!({
        "name": name, "revision": rebound["revision"], "rules": rebound["rules"], "evaluation": null
    })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["evaluation"], Value::Null);
    assert_eq!(cleared["rules"], rebound["rules"]);
    assert!(matches!(
        inspect(&d, &ctx, &args, false, &yes).await,
        Outcome::Manual(ORDINARY)
    ));

    vault.set(name, "synthetic-access-token").unwrap();
    let (_, fresh) = call("GET", get, Value::Null).await;
    assert_eq!(fresh["evaluation"], Value::Null);
    let save_unpinned = |rev: &Value| {
        json!({"name":name,"revision":rev,"rules":["Allow HTTPS status checks on example.org.", "Only read the private state endpoint."],
       "evaluation":{"provider":"google","share_context":true}})
    };
    let mut no_consent = save_unpinned(&fresh["revision"]);
    no_consent["evaluation"]["share_context"] = json!(false);
    assert_eq!(
        call("PUT", edit, no_consent).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, unpinned) = call("PUT", edit, save_unpinned(&fresh["revision"])).await;
    assert_eq!(status, StatusCode::OK, "{unpinned}");
    assert_eq!(unpinned["evaluation"]["provider"], "google");
    assert_eq!(unpinned["evaluation"]["share_context"], true);
    assert!(unpinned["evaluation"].get("url").is_none());
    for (decision, reason) in [(Verdict::Unknown, UNCERTAIN), (Verdict::Risk, RISK)] {
        let ask = Fake {
            unpinned_https: true,
            ..Fake::new(decision)
        };
        assert!(matches!(
            inspect(&d, &ctx, &args, false, &ask).await,
            Outcome::Manual(r) if r == reason
        ));
        assert_eq!(ask.judges.load(Ordering::SeqCst), 1);
        assert_eq!(ask.reads.load(Ordering::SeqCst), 0);
    }
    let permitted = Fake {
        unpinned_https: true,
        ..Fake::new(Verdict::Match)
    };
    let Outcome::Handled(result) = inspect(&d, &ctx, &args, false, &permitted).await else {
        panic!("unpinned HTTPS request was not dispatched")
    };
    assert_eq!(result["data"]["executor"], "vault_exact_https");
    assert_eq!(permitted.judges.load(Ordering::SeqCst), 1);
    assert_eq!(permitted.reads.load(Ordering::SeqCst), 1);
    let credential_path = json!({"command":args["command"].as_str().unwrap().replace("/private-state", "/private-state/synthetic-access-token")});
    let leak_check = Fake {
        unpinned_https: true,
        ..Fake::new(Verdict::Match)
    };
    assert!(matches!(
        inspect(&d, &ctx, &credential_path, false, &leak_check).await,
        Outcome::Manual(_)
    ));
    assert_eq!(leak_check.judges.load(Ordering::SeqCst), 0);
    assert_eq!(leak_check.reads.load(Ordering::SeqCst), 0);
}
