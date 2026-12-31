//! Agent-first canvas backend: store, append-only op and comment logs, snapshots, share links, and renderer trait.

pub mod comments;
pub mod html;
pub mod links;
pub mod model;
pub mod render;
pub mod secrets;
pub mod store;
pub mod threads;
pub mod tokens;
pub mod tools;

pub use links::{
    CanvasLink, LinkError, extract_markdown_links, format_markdown_link, parse_canvas_ref,
};
pub use model::{
    Author, AuthorKind, Batch, BatchCommit, CANVAS_FORMAT_VERSION, CanvasError, CanvasSnapshot,
    Comment, CommentEvent, CommentRecord, CommentRequest, DEFAULT_FRAME_H, DEFAULT_FRAME_W, Frame, Instruction, Op,
    Pin, PinStatus, PinsFile, Share, ShareEvent, ShareRecord, ShareScope,
};
pub use render::{BlitzRenderer, ElementRect, FrameRenderer, RenderError, Rendered, StubRenderer};
pub use store::{
    CachedLayout, CanvasMeta, CanvasService, CanvasStore, CanvasSummary, CommentExtras,
    HIT_TEST_TIMEOUT, NewPin,
    RENDER_QUEUE_TIMEOUT, RENDER_TIMEOUT, SNAPSHOT_INTERVAL, THUMB_LINK_TTL_SECS,
    canvas_id_for_workspace, canvases_root, emit_canvas_rev_event, normalize_scale,
    signed_thumb_path, verify_signed_thumb,
};
pub use tools::{
    CANVAS_HTML_SUBSET_NOTE, CanvasApplyTool, CanvasPinsTool, CanvasReadTool, CanvasThumbnailTool,
    MAX_CANVAS_READ_BYTES, add_canvas_tools,
};

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn agent() -> Author {
        Author::agent("snippet")
    }

    #[test]
    fn link_parse_and_format_all_variants() {
        let cases = [
            ("canvas:proj-1/hero", "proj-1", "hero", None, None),
            (
                "canvas:proj-1/hero/btn-1",
                "proj-1",
                "hero",
                Some("btn-1"),
                None,
            ),
            ("canvas:proj-1/hero@42", "proj-1", "hero", None, Some(42)),
            (
                "canvas:proj-1/hero/btn-1@7",
                "proj-1",
                "hero",
                Some("btn-1"),
                Some(7),
            ),
        ];
        for (raw, cid, fid, el, rev) in cases {
            let parsed = parse_canvas_ref(raw).expect("valid canvas ref");
            assert_eq!(parsed.canvas_id, cid);
            assert_eq!(parsed.frame_id, fid);
            assert_eq!(parsed.el_id.as_deref(), el);
            assert_eq!(parsed.rev, rev);
            assert_eq!(parsed.to_ref(), raw);
        }

        let md = format_markdown_link(
            "Hero [v2]",
            &CanvasLink::new("proj-1", "hero", Some("cta".into()), Some(9)),
        );
        assert_eq!(md, "[Hero  v2](canvas:proj-1/hero/cta@9)");

        let extracted =
            extract_markdown_links(&format!("Check {md} and [other](https://example.com)"));
        assert_eq!(extracted.len(), 1);
        assert_eq!(extracted[0].0, "Hero  v2");
        assert_eq!(extracted[0].1.rev, Some(9));

        for bad in [
            "artifact:a/b@1",
            "canvas:only-one",
            "canvas:a/b/c/d",
            "canvas:../evil/frame",
            "canvas:a/b@abc",
            "canvas:a/b@",
            "canvas:/frame",
        ] {
            assert!(parse_canvas_ref(bad).is_err(), "expected error for {bad}");
        }
    }

    #[test]
    fn batch_atomicity_rolls_back_on_failure() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();

        let commit = store
            .apply_batch(
                "create hero".into(),
                vec![Op::CreateFrame {
                    id: Some("hero".into()),
                    title: "Hero".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 1440.0,
                    h: 900.0,
                    html: "<div>v1</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        assert_eq!(commit.rev, 1);

        // Second batch succeeds on op 1 (mutating hero) and fails on op 2 (missing frame).
        let err = store.apply_batch(
            "broken batch".into(),
            vec![
                Op::SetHtml {
                    frame_id: "hero".into(),
                    html: "<div>should-not-persist</div>".into(),
                },
                Op::MoveFrame {
                    frame_id: "missing-frame".into(),
                    x: 10.0,
                    y: 20.0,
                    w: None,
                    h: None,
                    title: None,
                },
            ],
            agent(),
            None,
        );
        assert!(matches!(err, Err(CanvasError::FrameNotFound(_))));

        // In-memory state, rev, and on-disk replay are untouched.
        assert_eq!(store.rev(), 1);
        assert!(
            store.frame("hero").unwrap().html.contains("v1")
                && store.frame("hero").unwrap().html.starts_with("<div")
        );
        assert_eq!(store.ops_since(0).len(), 1);

        let reopened = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(reopened.rev(), 1);
        assert!(
            reopened.frame("hero").unwrap().html.contains("v1")
                && reopened.frame("hero").unwrap().html.starts_with("<div")
        );
    }

    #[test]
    fn revert_and_revert_of_revert_preserve_history() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();

        let b1 = store
            .apply_batch(
                "create hero".into(),
                vec![Op::CreateFrame {
                    id: Some("hero".into()),
                    title: "Hero".into(),
                    x: 10.0,
                    y: 20.0,
                    w: 1200.0,
                    h: 800.0,
                    html: "<section>v1</section>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();

        let b2 = store
            .apply_batch(
                "update hero".into(),
                vec![
                    Op::SetHtml {
                        frame_id: "hero".into(),
                        html: "<section>v2</section>".into(),
                    },
                    Op::MoveFrame {
                        frame_id: "hero".into(),
                        x: 100.0,
                        y: 200.0,
                        w: Some(1440.0),
                        h: Some(900.0),
                        title: Some("Hero Updated".into()),
                    },
                ],
                agent(),
                None,
            )
            .unwrap();

        // Revert b2 -> back to v1 geometry & html, appended as rev 3.
        let r1 = store.revert_batch(&b2.batch_id, agent(), None).unwrap();
        assert_eq!(r1.rev, 3);
        let hero = store.frame("hero").unwrap();
        assert!(hero.html.contains("v1") && hero.html.starts_with("<section"));
        assert_eq!(
            (hero.x, hero.y, hero.w, hero.h),
            (10.0, 20.0, 1200.0, 800.0)
        );
        assert_eq!(hero.title, "Hero");

        // Revert of revert -> back to v2 geometry & html, appended as rev 4.
        let r2 = store.revert_batch(&r1.batch_id, agent(), None).unwrap();
        assert_eq!(r2.rev, 4);
        let hero = store.frame("hero").unwrap();
        assert!(hero.html.contains("v2") && hero.html.starts_with("<section"));
        assert_eq!(
            (hero.x, hero.y, hero.w, hero.h),
            (100.0, 200.0, 1440.0, 900.0)
        );
        assert_eq!(hero.title, "Hero Updated");

        // Revert creation -> frame removed at rev 5; revert that -> restored at rev 6.
        let del = store.revert_batch(&b1.batch_id, agent(), None).unwrap();
        assert_eq!(del.rev, 5);
        assert!(store.frame("hero").is_none());

        let restore = store.revert_batch(&del.batch_id, agent(), None).unwrap();
        assert_eq!(restore.rev, 6);
        let hero = store.frame("hero").unwrap();
        assert!(hero.html.contains("v2") && hero.html.starts_with("<section"));

        // History was never rewritten: all 6 batches exist in order.
        assert_eq!(store.ops_since(0).len(), 6);
    }

    #[test]
    fn store_replay_determinism_across_snapshot_boundary() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();

        store
            .apply_batch(
                "seed".into(),
                vec![Op::CreateFrame {
                    id: Some("board".into()),
                    title: "Board".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 1440.0,
                    h: 900.0,
                    html: "<div>0</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();

        // Cross SNAPSHOT_INTERVAL (50) and add 5 more ops after snapshot.
        for i in 1..=55 {
            store
                .apply_batch(
                    format!("step {i}"),
                    vec![
                        Op::SetHtml {
                            frame_id: "board".into(),
                            html: format!("<div>{i}</div>"),
                        },
                        Op::MoveFrame {
                            frame_id: "board".into(),
                            x: i as f32 * 5.0,
                            y: i as f32 * 2.0,
                            w: None,
                            h: None,
                            title: None,
                        },
                    ],
                    agent(),
                    None,
                )
                .unwrap();
        }
        assert_eq!(store.rev(), 56);
        assert!(
            dir.path()
                .join("proj/snapshots/rev-00000050.json")
                .is_file()
        );

        // Reopen using snapshot + tail ops.
        let from_snap = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(from_snap.rev(), store.rev());
        assert_eq!(from_snap.frames(), store.frames());

        // Delete snapshots and reopen from raw ops.jsonl only — must match byte-for-byte.
        std::fs::remove_dir_all(dir.path().join("proj/snapshots")).unwrap();
        let from_log_only = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(from_log_only.rev(), store.rev());
        assert_eq!(from_log_only.frames(), store.frames());
    }

    #[test]
    fn stub_renderer_and_cache_keying() {
        let dir = TempDir::new().unwrap();
        let svc = CanvasService::with_stub_renderer(dir.path().to_path_buf());
        {
            let store = svc.store("proj").unwrap();
            let mut s = store.lock().unwrap();
            s.apply_batch(
                "create".into(),
                vec![Op::CreateFrame {
                    id: Some("card".into()),
                    title: "Card".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 200.0,
                    h: 100.0,
                    html: "<div>hi</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        }

        let (p1, png1, layout1) = svc.render_frame_cached("proj", "card", None, 0.5).unwrap();
        assert_eq!((layout1.width, layout1.height, layout1.rev), (100, 50, 1));
        assert!(png1.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]));
        assert!(p1.is_file());

        // Second call hits cache; higher scale creates distinct cache file.
        let (p2, png2, layout2) = svc.render_frame_cached("proj", "card", None, 1.0).unwrap();
        assert_ne!(p1, p2);
        assert_eq!((layout2.width, layout2.height), (200, 100));
        assert!(png2.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]));

        // Signed thumb verification roundtrip.
        let url = signed_thumb_path("secret", "proj", "card", 1, 1000, 60);
        let parts: Vec<&str> = url.split('/').collect();
        // /a/canvas/{exp}/{sig}/{canvas_id}/{frame_id}/{rev}/{scale}/thumb.png
        let exp: i64 = parts[3].parse().unwrap();
        let sig = parts[4];
        assert!(verify_signed_thumb(
            "secret", exp, sig, "proj", "card", 1, 1000
        ));
        assert!(!verify_signed_thumb(
            "wrong", exp, sig, "proj", "card", 1, 1000
        ));
    }

    #[test]
    fn tokens_theme_renders_revert_replay_and_secrets_never_enter_history() {
        use std::collections::BTreeMap;
        let dir = TempDir::new().unwrap();
        let svc = CanvasService::new(dir.path().to_path_buf(), std::sync::Arc::new(BlitzRenderer));
        let pixel = |png: &[u8]| {
            let img = image::load_from_memory(png).unwrap().to_rgb8();
            img.get_pixel(10, 10).0
        };
        let set = |name: &str, value: Option<&str>| Op::SetTokens {
            tokens: BTreeMap::from([(name.to_string(), value.map(str::to_string))]),
        };
        let store = svc.store("proj").unwrap();
        let first = {
            let mut s = store.lock().unwrap();
            let c = s
                .apply_batch(
                    "card".into(),
                    vec![Op::CreateFrame {
                        id: Some("card".into()),
                        title: "Card".into(),
                        x: 0.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: r#"<div id="box" style="width:100px;height:100px;background:var(--sn-accent)"></div>"#.into(),
                    }],
                    agent(),
                    None,
                )
                .unwrap();
            assert!(c.notes.is_empty());
            c
        };
        let (_, png, _) = svc.render_frame_cached("proj", "card", None, 1.0).unwrap();
        assert_eq!(pixel(&png), [0x9D, 0xB0, 0xFF]);

        let themed = {
            let mut s = store.lock().unwrap();
            let c = s
                .apply_batch(
                    "retheme".into(),
                    vec![set("sn-accent", Some("#ff0000"))],
                    agent(),
                    None,
                )
                .unwrap();
            assert_eq!(c.frame_ids, vec!["card".to_string()]);
            assert_eq!(s.tokens()["--sn-accent"], "#ff0000");
            c
        };
        let (_, png, _) = svc.render_frame_cached("proj", "card", None, 1.0).unwrap();
        assert_eq!(pixel(&png), [0xFF, 0x00, 0x00]);
        let (_, png, _) = svc
            .render_frame_cached("proj", "card", Some(first.rev), 1.0)
            .unwrap();
        assert_eq!(
            pixel(&png),
            [0x9D, 0xB0, 0xFF],
            "historical render keeps its theme"
        );

        {
            let mut s = store.lock().unwrap();
            let el = html::element_ids(&s.frame("card").unwrap().html)[0].clone();
            let patch = |prop: &str, value: &str| Op::Dom {
                frame_id: "card".into(),
                dom: html::DomOp::Patch {
                    el_id: el.clone(),
                    attrs: vec![],
                    style: vec![(prop.into(), Some(value.into()))],
                    text: None,
                },
            };
            let err = s
                .apply_batch(
                    "raw colour".into(),
                    vec![patch("background", "#00ff00")],
                    agent(),
                    None,
                )
                .unwrap_err();
            assert!(err.to_string().contains("var(--token)"), "{err}");
            s.apply_batch(
                "brand".into(),
                vec![
                    set("--brand", Some("#00ff00")),
                    patch("background", "var(--brand)"),
                ],
                agent(),
                None,
            )
            .unwrap();
            let attr_bypass = Op::Dom {
                frame_id: "card".into(),
                dom: html::DomOp::Patch {
                    el_id: el.clone(),
                    attrs: vec![("style".into(), Some("color: red".into()))],
                    style: vec![],
                    text: None,
                },
            };
            assert!(
                s.apply_batch("bypass".into(), vec![attr_bypass], agent(), None)
                    .is_err()
            );

            let noted = s
                .apply_batch(
                    "literal".into(),
                    vec![Op::SetHtml {
                        frame_id: "card".into(),
                        html: r#"<div style="color:#123456">x</div>"#.into(),
                    }],
                    agent(),
                    None,
                )
                .unwrap();
            assert_eq!(noted.notes.len(), 1);
            let inner = html::element_ids(&s.frame("card").unwrap().html)[0].clone();
            let to_token = s
                .apply_batch(
                    "tokenise".into(),
                    vec![Op::Dom {
                        frame_id: "card".into(),
                        dom: html::DomOp::Patch {
                            el_id: inner,
                            attrs: vec![],
                            style: vec![("color".into(), Some("var(--sn-text)".into()))],
                            text: None,
                        },
                    }],
                    agent(),
                    None,
                )
                .unwrap();
            s.revert_batch(&to_token.batch_id, agent(), None).unwrap();
            assert!(s.frame("card").unwrap().html.contains("#123456"));

            let rev_before = s.rev();
            let fake = format!("ghp_{}", "a1b2c3d4e5f6g7h8i9j0a1b2c3d4e5f6g7h8");
            for bad in [
                Op::SetHtml {
                    frame_id: "card".into(),
                    html: format!("<p>{fake}</p>"),
                },
                Op::Dom {
                    frame_id: "card".into(),
                    dom: html::DomOp::Insert {
                        parent_id: el.clone(),
                        index: 0,
                        html: "<a href=\"#x\" data-cv-src=\"https://api.example.com/v1?api_key=abc123def456\">x</a>".into(),
                    },
                },
            ] {
                let err = s.apply_batch("leak".into(), vec![bad], agent(), None).unwrap_err();
                assert!(matches!(err, CanvasError::SecretRejected(_)), "{err}");
                assert!(!err.to_string().contains(&fake));
            }
            assert!(
                s.apply_batch(fake.clone(), vec![set("--x", Some("4px"))], agent(), None)
                    .is_err()
            );
            assert_eq!(s.rev(), rev_before);
            let raw = std::fs::read_to_string(dir.path().join("proj/ops.jsonl")).unwrap();
            assert!(!raw.contains(&fake) && !raw.contains("abc123def456"));

            s.revert_batch(&themed.batch_id, agent(), None).unwrap();
            assert_eq!(s.tokens()["--sn-accent"], "#9DB0FF");
            assert!(s.token_overrides().contains_key("--brand"));
        }
        drop(store);
        let reopened = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(
            reopened
                .token_overrides()
                .get("--brand")
                .map(String::as_str),
            Some("#00ff00")
        );
        assert!(!reopened.token_overrides().contains_key("--sn-accent"));
        assert_eq!(
            reopened
                .token_overrides_at_rev(themed.rev)
                .get("--sn-accent")
                .map(String::as_str),
            Some("#ff0000")
        );
    }

    #[test]
    fn canvas_read_cap_events_surface_and_link_passthrough() {
        // 1. Read output cap triggers truncation + narrowing hint.
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();
        let big_html = "<div>".to_string() + &"x".repeat(4000) + "</div>";
        store
            .apply_batch(
                "big".into(),
                vec![Op::CreateFrame {
                    id: Some("big".into()),
                    title: "Big".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 1440.0,
                    h: 900.0,
                    html: big_html,
                }],
                agent(),
                None,
            )
            .unwrap();
        let capped = tools::build_read_payload(&store, Default::default(), 600);
        assert_eq!(capped["truncated"], true);
        assert!(capped["hint"].as_str().unwrap().contains("frame_id"));

        // 2. Websocket device event carries exact canvas_rev payload.
        let mut rx = crate::session::subscribe_device_events();
        let commit = BatchCommit {
            canvas_id: "proj".into(),
            rev: 7,
            batch_id: "b-test".into(),
            label: "refine card".into(),
            frame_ids: vec!["big".into()],
            created_ids: vec![],
            links: vec!["[Big](canvas:proj/big@7)".into()],
            notes: vec![],
        };
        emit_canvas_rev_event(&commit);
        let ev = rx.try_recv().expect("canvas_rev event emitted");
        assert_eq!(ev["type"], "canvas_rev");
        assert_eq!(ev["rev"], 7);
        assert_eq!(ev["batch_id"], "b-test");
        assert_eq!(ev["label"], "refine card");
        assert_eq!(ev["frame_ids"], serde_json::json!(["big"]));

        // 3. Surface lowering routes all four canvas actions properly.
        for (action, expected_tool) in [
            ("read", "canvas_read"),
            ("apply", "canvas_apply"),
            ("thumbnail", "canvas_thumbnail"),
            ("pins", "canvas_pins"),
        ] {
            let lowered = crate::surface::lower(
                "canvas",
                &serde_json::json!({"action": action, "op": "list"}),
            )
            .unwrap()
            .unwrap();
            assert_eq!(lowered.0, expected_tool);
            if action == "pins" {
                assert_eq!(lowered.1["action"], "list");
            }
        }

        // 4. Transcript/message sanitiser preserves canvas: markdown links untouched.
        let msg = "Updated [Hero](canvas:proj/hero/btn-1@3) ready for review.";
        assert_eq!(crate::sanitize::clean_user_text(msg).as_deref(), Some(msg));
    }

    #[test]
    fn dom_op_replay_determinism_across_multiple_frames_and_reopen() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();

        store
            .apply_batch(
                "create f1".into(),
                vec![Op::CreateFrame {
                    id: Some("f1".into()),
                    title: "F1".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 800.0,
                    h: 600.0,
                    html: "<div>one</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        store
            .apply_batch(
                "create f2".into(),
                vec![Op::CreateFrame {
                    id: Some("f2".into()),
                    title: "F2".into(),
                    x: 900.0,
                    y: 0.0,
                    w: 800.0,
                    h: 600.0,
                    html: "<div>two</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();

        let f1_root = html::element_ids(&store.frame("f1").unwrap().html)[0].clone();
        let ins = store
            .apply_batch(
                "insert child".into(),
                vec![Op::Dom {
                    frame_id: "f1".into(),
                    dom: html::DomOp::Insert {
                        parent_id: f1_root,
                        index: 0,
                        html: "<p>inserted</p>".into(),
                    },
                }],
                agent(),
                None,
            )
            .unwrap();
        let inserted_id = ins.created_ids[0].clone();
        let after_ins_html = store.frame("f1").unwrap().html;

        store
            .apply_batch(
                "patch inserted".into(),
                vec![Op::Dom {
                    frame_id: "f1".into(),
                    dom: html::DomOp::Patch {
                        el_id: inserted_id.clone(),
                        attrs: vec![("class".into(), Some("accent".into()))],
                        style: vec![("color".into(), Some("var(--sn-accent)".into()))],
                        text: Some("patched".into()),
                    },
                }],
                agent(),
                None,
            )
            .unwrap();

        // Reopen from disk and check both final state and historical frame_at_rev(3).
        let reopened = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(reopened.frames(), store.frames());
        assert_eq!(
            reopened.frame_at_rev("f1", 3).unwrap().unwrap().html,
            after_ins_html
        );
    }

    #[test]
    fn format_version_rejects_future_snapshot_and_ops() {
        let dir = TempDir::new().unwrap();
        let proj = dir.path().join("future");
        std::fs::create_dir_all(&proj).unwrap();
        std::fs::write(
            proj.join("ops.jsonl"),
            r#"{"format_version":99,"rev":1,"batch_id":"b-1","author":{"kind":"user","id":"u"},"ts":1,"label":"x","ops":[]}"#,
        )
        .unwrap();
        let err = CanvasStore::open(dir.path(), "future").unwrap_err();
        assert!(matches!(
            err,
            CanvasError::UnsupportedFormatVersion { found: 99, .. }
        ));
    }

    #[test]
    fn concurrent_writers_have_monotonic_revs_and_consistent_replay() {
        let dir = TempDir::new().unwrap();
        let svc = std::sync::Arc::new(CanvasService::with_stub_renderer(dir.path().to_path_buf()));
        let mut handles = Vec::new();
        for t in 0..4 {
            let svc = svc.clone();
            handles.push(std::thread::spawn(move || {
                let mut revs = Vec::new();
                for i in 0..10 {
                    let store = svc.store("conc").unwrap();
                    let mut s = store.lock().unwrap();
                    let c = s
                        .apply_batch(
                            format!("t{t}-{i}"),
                            vec![Op::CreateFrame {
                                id: Some(format!("f-{t}-{i}")),
                                title: format!("F {t}-{i}"),
                                x: 0.0,
                                y: 0.0,
                                w: 200.0,
                                h: 100.0,
                                html: format!("<div>{t}-{i}</div>"),
                            }],
                            Author::agent("a"),
                            None,
                        )
                        .unwrap();
                    revs.push(c.rev);
                }
                revs
            }));
        }
        let mut all_revs: Vec<u64> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        all_revs.sort();
        assert_eq!(all_revs, (1..=40).collect::<Vec<u64>>());

        let reopened = CanvasStore::open(dir.path(), "conc").unwrap();
        assert_eq!(reopened.rev(), 40);
        assert_eq!(reopened.frames().len(), 40);
    }

    #[tokio::test]
    async fn render_timeout_and_utf8_read_cap() {
        struct SlowRenderer;
        impl FrameRenderer for SlowRenderer {
            fn render(
                &self,
                _html: &str,
                _w: u32,
                _h: u32,
                _s: f32,
            ) -> Result<Rendered, RenderError> {
                std::thread::sleep(std::time::Duration::from_millis(250));
                StubRenderer.render("", 10, 10, 1.0)
            }
            fn hit_test(&self, _html: &str, _w: u32, _x: f32, _y: f32) -> Option<String> {
                None
            }
        }
        // The timed-out render still writes its cache, which would recreate a dropped TempDir.
        let svc = std::sync::Arc::new(CanvasService::new(
            crate::test_dirs::fixture_dir(),
            std::sync::Arc::new(SlowRenderer),
        ));
        {
            let store = svc.store("slow").unwrap();
            let mut s = store.lock().unwrap();
            s.apply_batch(
                "create".into(),
                vec![Op::CreateFrame {
                    id: Some("f".into()),
                    title: "F".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 100.0,
                    h: 100.0,
                    html: format!("<div>{}</div>", "🚀".repeat(500)),
                }],
                agent(),
                None,
            )
            .unwrap();
            // Verify UTF-8 byte cap never exceeds max_bytes on multi-byte HTML or oversized since_rev batch.
            let read_frame = tools::build_read_payload(
                &s,
                tools::CanvasReadArgs {
                    frame_id: Some("f".into()),
                    ..Default::default()
                },
                600,
            );
            assert_eq!(read_frame["truncated"], true);
            assert!(serde_json::to_string(&read_frame).unwrap().len() <= 600);

            let read_ops = tools::build_read_payload(
                &s,
                tools::CanvasReadArgs {
                    since_rev: Some(0),
                    ..Default::default()
                },
                600,
            );
            assert_eq!(read_ops["truncated"], true);
            assert!(serde_json::to_string(&read_ops).unwrap().len() <= 600);
        }
        let err = svc
            .render_frame_cached_async(
                "slow".into(),
                "f".into(),
                None,
                1.0,
                std::time::Duration::from_millis(30),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CanvasError::Render(RenderError::Timeout)));
    }

    #[test]
    fn create_and_list_canvases_order_and_ids() {
        let dir = TempDir::new().unwrap();
        let svc = CanvasService::with_stub_renderer(dir.path().to_path_buf());
        let a = svc.create_canvas("Q4 Planning Board!").unwrap();
        assert!(a.canvas_id.starts_with("q4-planning-board-"));
        assert_eq!(a.title, "Q4 Planning Board!");
        let b = svc.create_canvas("   ").unwrap_err();
        assert!(matches!(b, CanvasError::InvalidArgument(_)));
        let emoji = svc.create_canvas("\u{1f680}").unwrap();
        assert!(emoji.canvas_id.starts_with("canvas-"));
        let link = format_markdown_link("x", &CanvasLink::new(&a.canvas_id, "f", None, None));
        assert_eq!(extract_markdown_links(&link).len(), 1);

        std::thread::sleep(std::time::Duration::from_millis(1100));
        let store = svc.store(&a.canvas_id).unwrap();
        store
            .lock()
            .unwrap()
            .apply_batch(
                "one".into(),
                vec![Op::CreateFrame {
                    id: Some("f".into()),
                    title: "F".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 100.0,
                    h: 100.0,
                    html: "<div>x</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        let fresh = CanvasService::with_stub_renderer(dir.path().to_path_buf());
        let list = fresh.list_canvases().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].canvas_id, a.canvas_id);
        assert_eq!(list[0].frames, 1);
        assert_eq!(list[0].title, "Q4 Planning Board!");
    }

    #[test]
    fn apply_rejects_content_the_sanitiser_would_drop() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();
        let mk = |html: &str| Op::CreateFrame {
            id: Some("f".into()),
            title: "F".into(),
            x: 0.0,
            y: 0.0,
            w: 100.0,
            h: 100.0,
            html: html.into(),
        };
        let err = store
            .apply_batch(
                "bad".into(),
                vec![mk(
                    "<div onclick=\"x()\" style=\"background:url(http://a/b.png)\"><script>1</script></div>",
                )],
                agent(),
                None,
            )
            .unwrap_err()
            .to_string();
        for needle in ["<script>", "onclick", "url("] {
            assert!(err.contains(needle), "{err}");
        }
        assert_eq!(store.rev(), 0);
        store
            .apply_batch(
                "ok".into(),
                vec![mk("<div style=\"color:red /* c */\"><p>hi</p></div>")],
                agent(),
                None,
            )
            .unwrap();
    }

    #[tokio::test]
    async fn render_queue_cache_bypass_wait_coalescing_and_overload() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingRenderer {
            calls: AtomicUsize,
            delay_ms: u64,
        }
        impl FrameRenderer for CountingRenderer {
            fn render(&self, _html: &str, w: u32, h: u32, s: f32) -> Result<Rendered, RenderError> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                if self.delay_ms > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(self.delay_ms));
                }
                StubRenderer.render("", w, h, s)
            }
            fn hit_test(&self, _html: &str, _w: u32, _x: f32, _y: f32) -> Option<String> {
                None
            }
        }

        let dir = TempDir::new().unwrap();
        let renderer = std::sync::Arc::new(CountingRenderer {
            calls: AtomicUsize::new(0),
            delay_ms: 40,
        });
        let svc = std::sync::Arc::new(CanvasService::new(
            dir.path().to_path_buf(),
            renderer.clone(),
        ));
        {
            let store = svc.store("q").unwrap();
            let mut s = store.lock().unwrap();
            s.apply_batch(
                "seed".into(),
                vec![
                    Op::CreateFrame {
                        id: Some("cached".into()),
                        title: "Cached".into(),
                        x: 0.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: "<div>cached</div>".into(),
                    },
                    Op::CreateFrame {
                        id: Some("queued".into()),
                        title: "Queued".into(),
                        x: 120.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: "<div>queued</div>".into(),
                    },
                    Op::CreateFrame {
                        id: Some("coalesce".into()),
                        title: "Coalesce".into(),
                        x: 240.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: "<div>coalesce</div>".into(),
                    },
                    Op::CreateFrame {
                        id: Some("shed".into()),
                        title: "Shed".into(),
                        x: 360.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: "<div>shed</div>".into(),
                    },
                ],
                agent(),
                None,
            )
            .unwrap();
        }

        // Prime disk cache for `cached`.
        svc.render_frame_cached_async(
            "q".into(),
            "cached".into(),
            None,
            1.0,
            std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(renderer.calls.load(Ordering::SeqCst), 1);

        // Hold all render semaphore permits.
        let permits = svc
            .render_semaphore()
            .clone()
            .acquire_many_owned(4)
            .await
            .unwrap();

        // 1. Cached thumb returns immediately even with all permits held and tiny timeouts.
        let (_, png, _) = svc
            .render_frame_cached_async_with_queue_timeout(
                "q".into(),
                "cached".into(),
                None,
                1.0,
                std::time::Duration::from_millis(20),
                std::time::Duration::from_millis(20),
            )
            .await
            .unwrap();
        assert!(png.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]));
        assert_eq!(renderer.calls.load(Ordering::SeqCst), 1);

        // 2. Saturated queue returns RenderError::Overloaded when permit wait expires.
        let err = svc
            .render_frame_cached_async_with_queue_timeout(
                "q".into(),
                "shed".into(),
                None,
                1.0,
                std::time::Duration::from_secs(5),
                std::time::Duration::from_millis(30),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CanvasError::Render(RenderError::Overloaded)));

        // 3. Queued render waits longer than render_timeout while permits are held,
        //    then completes cleanly once permits free within queue_timeout.
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(120)).await;
            drop(permits);
        });
        let (_, png, _) = svc
            .render_frame_cached_async_with_queue_timeout(
                "q".into(),
                "queued".into(),
                None,
                1.0,
                std::time::Duration::from_millis(100),
                std::time::Duration::from_secs(2),
            )
            .await
            .unwrap();
        release.await.unwrap();
        assert!(png.starts_with(&[137, 80, 78, 71, 13, 10, 26, 10]));
        assert_eq!(renderer.calls.load(Ordering::SeqCst), 2);

        // 4. Duplicate concurrent renders of the same (canvas, frame, rev, scale) coalesce to 1 render.
        let mut futs = Vec::new();
        for _ in 0..6 {
            let svc = svc.clone();
            futs.push(tokio::spawn(async move {
                svc.render_frame_cached_async(
                    "q".into(),
                    "coalesce".into(),
                    None,
                    1.0,
                    std::time::Duration::from_secs(2),
                )
                .await
            }));
        }
        let mut first_png = None;
        for f in futs {
            let (_, bytes, _) = f.await.unwrap().unwrap();
            if let Some(ref prev) = first_png {
                assert_eq!(&bytes, prev);
            } else {
                first_png = Some(bytes);
            }
        }
        assert_eq!(renderer.calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn thumbnail_cache_scales_with_frame_count_and_enforces_limits() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingRenderer(AtomicUsize);
        impl FrameRenderer for CountingRenderer {
            fn render(&self, _html: &str, w: u32, h: u32, s: f32) -> Result<Rendered, RenderError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                StubRenderer.render("", w, h, s)
            }
            fn hit_test(&self, _html: &str, _w: u32, _x: f32, _y: f32) -> Option<String> {
                None
            }
        }

        assert_eq!(store::cache_entry_limit(1), 64);
        assert_eq!(store::cache_entry_limit(100), 300);
        assert_eq!(store::cache_entry_limit(362), 1086);
        assert_eq!(store::cache_entry_limit(1000), 2048);

        let dir = TempDir::new().unwrap();
        let renderer = std::sync::Arc::new(CountingRenderer(AtomicUsize::new(0)));
        let svc = CanvasService::new(dir.path().to_path_buf(), renderer.clone());

        let ops: Vec<Op> = (0..100)
            .map(|i| Op::CreateFrame {
                id: Some(format!("f-{i:03}")),
                title: format!("F {i}"),
                x: (i as f32) * 100.0,
                y: 0.0,
                w: 80.0,
                h: 60.0,
                html: format!("<div>{i}</div>"),
            })
            .collect();
        svc.store("many")
            .unwrap()
            .lock()
            .unwrap()
            .apply_batch("seed 100".into(), ops, agent(), None)
            .unwrap();

        // Render all 100 frames at one scale; all 100 must remain cached.
        for i in 0..100 {
            svc.render_frame_cached("many", &format!("f-{i:03}"), None, 1.0)
                .unwrap();
        }
        assert_eq!(renderer.0.load(Ordering::SeqCst), 100);

        // Repeat all 100: zero additional renders.
        for i in 0..100 {
            svc.render_frame_cached("many", &format!("f-{i:03}"), None, 1.0)
                .unwrap();
        }
        assert_eq!(renderer.0.load(Ordering::SeqCst), 100);

        let cache_dir = dir.path().join("many/cache");
        let count_pngs = || {
            std::fs::read_dir(&cache_dir)
                .unwrap()
                .flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("png"))
                .count()
        };
        assert_eq!(count_pngs(), 100);

        // Entry-count eviction past cap.
        store::prune_cache_dir_with_limits(&cache_dir, 40, u64::MAX);
        assert_eq!(count_pngs(), 40);

        // Byte-size eviction past cap.
        store::prune_cache_dir_with_limits(&cache_dir, 1000, 1024);
        let remaining_bytes: u64 = std::fs::read_dir(&cache_dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.metadata().ok().map(|m| m.len()))
            .sum();
        assert!(remaining_bytes <= 1024, "remaining_bytes={remaining_bytes}");
        assert!(count_pngs() < 40);
    }

    #[test]
    fn frame_at_rev_is_fast_for_unchanged_and_accurate_for_history() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "big").unwrap();
        let body = format!("<div>{}</div>", "<p>item</p>".repeat(50));

        // Create 60 frames in separate batches so rev reaches 60 and triggers snapshot at 50 + 10 tail ops.
        for i in 0..60 {
            store
                .apply_batch(
                    format!("add {i}"),
                    vec![Op::CreateFrame {
                        id: Some(format!("f-{i:03}")),
                        title: format!("F {i}"),
                        x: (i as f32) * 100.0,
                        y: 0.0,
                        w: 100.0,
                        h: 100.0,
                        html: body.clone(),
                    }],
                    agent(),
                    None,
                )
                .unwrap();
        }
        // Mutate f-000 at rev 61, then delete f-001 at rev 62.
        store
            .apply_batch(
                "edit f-000".into(),
                vec![Op::SetHtml {
                    frame_id: "f-000".into(),
                    html: "<div>v2</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        store
            .apply_batch(
                "delete f-001".into(),
                vec![Op::DeleteFrame {
                    frame_id: "f-001".into(),
                }],
                agent(),
                None,
            )
            .unwrap();

        // Cold reopen with 12 tail ops after rev-50 snapshot must be fast.
        let t0 = std::time::Instant::now();
        let reopened = CanvasStore::open(dir.path(), "big").unwrap();
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(2),
            "reopen took {:?}",
            t0.elapsed()
        );

        // Querying all 58 unchanged frames at their own rev (< canvas rev 62) uses O(1) fast path.
        let t1 = std::time::Instant::now();
        for i in 2..60 {
            let fid = format!("f-{i:03}");
            let f = reopened
                .frame_at_rev(&fid, (i + 1) as u64)
                .unwrap()
                .unwrap();
            assert_eq!(f.rev, (i + 1) as u64);
        }
        assert!(
            t1.elapsed() < std::time::Duration::from_millis(200),
            "58 frame_at_rev lookups took {:?}",
            t1.elapsed()
        );

        // Historical lookups still return exact pre-edit, pre-create, and pre-delete states.
        assert!(reopened.frame_at_rev("f-005", 2).unwrap().is_none());
        let old_f0 = reopened.frame_at_rev("f-000", 1).unwrap().unwrap();
        assert!(old_f0.html.contains("item"));
        assert_eq!(old_f0.rev, 1);
        let new_f0 = reopened.frame_at_rev("f-000", 61).unwrap().unwrap();
        assert!(new_f0.html.contains("v2"));
        assert!(reopened.frame_at_rev("f-001", 2).unwrap().is_some());
        assert!(reopened.frame_at_rev("f-001", 62).unwrap().is_none());
    }

    #[test]
    fn comment_threads_replay_and_migrate_legacy_pins() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();
        store
            .apply_batch(
                "create".into(),
                vec![Op::CreateFrame {
                    id: Some("hero".into()),
                    title: "Hero".into(),
                    x: 0.0,
                    y: 0.0,
                    w: 100.0,
                    h: 100.0,
                    html: "<div>v1</div>".into(),
                }],
                agent(),
                None,
            )
            .unwrap();
        let new = |rev| NewPin {
            frame_id: "hero".into(),
            el_id: None,
            rev,
            dx: 0.1,
            dy: 0.2,
            text: "  Tighten  ".into(),
        };
        assert!(
            store
                .add_pin(new(Some(9)), Author::user("user"), None)
                .is_err()
        );
        let pin = store
            .add_pin(new(None), Author::user("user"), None)
            .unwrap();
        assert_eq!((pin.rev, pin.text.as_str()), (1, "Tighten"));
        store
            .update_pin(
                &pin.id,
                Some(PinStatus::Resolved),
                Some("Done".into()),
                None,
                agent(),
                None,
            )
            .unwrap();
        store
            .update_pin(
                &pin.id,
                Some(PinStatus::Resolved),
                None,
                None,
                agent(),
                None,
            )
            .unwrap();
        let reopened = store
            .update_pin(
                &pin.id,
                Some(PinStatus::Open),
                None,
                Some("Tighten more".into()),
                Author::user("user"),
                None,
            )
            .unwrap();
        assert!(reopened.resolved_by.is_none());
        assert_eq!(reopened.comments[0].text, "Tighten more");
        assert!(reopened.comments[0].edited_ts.is_some());
        let log = std::fs::read_to_string(dir.path().join("proj/comments.jsonl")).unwrap();
        assert_eq!(
            log.lines().count(),
            5,
            "open, reply, resolve, edit, reopen; repeat resolve is a no-op"
        );
        let replayed = CanvasStore::open(dir.path(), "proj").unwrap();
        assert_eq!(replayed.pin(&pin.id), Some(reopened));

        let legacy_root = dir.path().join("old");
        std::fs::create_dir_all(&legacy_root).unwrap();
        std::fs::write(
            legacy_root.join("pins.json"),
            r#"[{"id":"pin-1","frame_id":"f","dx":0.5,"dy":0.5,"text":"Fix","author":{"kind":"user","id":"user"},"status":"resolved","reply":"Fixed","created_ts":7}]"#,
        )
        .unwrap();
        let migrated = CanvasStore::open(dir.path(), "old").unwrap();
        let p = migrated.pin("pin-1").unwrap();
        assert_eq!(
            (p.status, p.reply.as_deref(), p.comments.len()),
            (PinStatus::Resolved, Some("Fixed"), 2)
        );
        assert!(legacy_root.join("comments.jsonl").is_file());
        assert_eq!(
            CanvasStore::open(dir.path(), "old").unwrap().pin("pin-1"),
            Some(p)
        );
    }

    #[test]
    fn share_links_store_only_hashes_and_honour_revoke_and_expiry() {
        let dir = TempDir::new().unwrap();
        let mut store = CanvasStore::open(dir.path(), "proj").unwrap();
        let (share, secret) = store
            .create_share(
                ShareScope::Comment,
                Some("client".into()),
                None,
                Author::user("user"),
            )
            .unwrap();
        let (_, short_secret) = store
            .create_share(ShareScope::View, None, Some(3600), Author::user("user"))
            .unwrap();
        assert!(
            store
                .create_share(ShareScope::View, None, Some(0), Author::user("user"))
                .is_err()
        );
        assert_eq!(
            store.verify_share(&secret).map(|s| s.scope),
            Some(ShareScope::Comment)
        );
        assert_eq!(
            store.verify_share(&short_secret).map(|s| s.scope),
            Some(ShareScope::View)
        );
        assert!(store.verify_share("0".repeat(64).as_str()).is_none());
        store.revoke_share(&share.id, Author::user("user")).unwrap();
        assert!(store.verify_share(&secret).is_none());
        let reopened = CanvasStore::open(dir.path(), "proj").unwrap();
        assert!(reopened.verify_share(&secret).is_none());
        assert!(reopened.verify_share(&short_secret).is_some());
        let raw = std::fs::read_to_string(dir.path().join("proj/shares.jsonl")).unwrap();
        assert!(!raw.contains(&secret) && !raw.contains(&short_secret));
    }
}
