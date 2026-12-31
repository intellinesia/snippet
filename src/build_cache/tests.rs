//! Every worktree and target here is a throwaway under a temp folder.

use super::*;
use crate::harness::HarnessState;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const GIB: u64 = 1 << 30;
const HOUR: i64 = 3600;
const NOW: i64 = 1_800_000_000;
const TAG: &str = "Signature: 8a477f597d28d172789f06886806bc55\n# created by cargo.\n";

fn target(name: &str, gib: u64, idle_hours: i64) -> Target {
    Target {
        worktree: PathBuf::from(name),
        name: name.into(),
        bytes: gib * GIB,
        last_used: NOW - idle_hours * HOUR,
        open_task: false,
        state: State::Eligible,
    }
}

/// 100 GiB in all, so a GiB is a point.
fn disk(free_pct: f64) -> Disk {
    Disk {
        total: 100 * GIB,
        avail: (free_pct * GIB as f64) as u64,
        low_pct: LOW_FREE_PCT,
        critical_pct: 5.0,
    }
}

fn picks(targets: &[Target], free_pct: f64) -> Vec<(&str, Reason)> {
    let mut out = Vec::new();
    choose(targets, &disk(free_pct), NOW, |i, reason| {
        out.push((targets[i].name.as_str(), reason));
        true
    });
    out
}

#[test]
fn policy_takes_aged_then_least_recent_until_within_budget() {
    let mut set = vec![
        target("new", 12, 1),
        target("older", 12, 5),
        target("open-task", 12, 30),
        target("busy", 30, 0),
    ];
    set[2].open_task = true;
    set[3].state = State::Kept("running".into());
    // 66 GiB: removing one leaves 54, so both without a task go.
    assert_eq!(
        picks(&set, 40.0),
        [("older", Reason::Budget), ("new", Reason::Budget)]
    );
    set[3].bytes = 14 * GIB;
    assert!(picks(&set, 40.0).is_empty(), "exactly on budget");
    set[1].last_used = NOW - 24 * HOUR;
    assert_eq!(picks(&set, 40.0), [("older", Reason::Age)]);
}

#[test]
fn a_low_disk_takes_only_enough_to_recover() {
    let set = [target("a", 1, 9), target("b", 2, 8), target("c", 2, 7)];
    assert_eq!(
        picks(&set, 14.5),
        [("a", Reason::LowDisk), ("b", Reason::LowDisk)],
        "15.5 is over the line but not clear of it"
    );
    assert_eq!(picks(&set, 13.0).len(), 3);
    assert!(picks(&set, 15.0).is_empty());

    // What could not be removed frees nothing, so the next one is tried.
    let mut tried = Vec::new();
    choose(&set, &disk(14.5), NOW, |i, _| {
        tried.push(i);
        i != 1
    });
    assert_eq!(tried, [0, 1, 2]);
}

#[test]
fn recent_and_open_task_targets_go_only_when_critical() {
    let mut set = [
        target("open-task", 1, 48),
        target("recent", 1, 0),
        target("cold", 1, 2),
        target("busy", 9, 48),
    ];
    set[0].open_task = true;
    set[1].last_used = NOW - GRACE_SECS + 1;
    set[3].state = State::Kept("running".into());
    assert_eq!(picks(&set, 6.0), [("cold", Reason::LowDisk)]);
    assert_eq!(
        picks(&set, 4.5),
        [
            ("cold", Reason::LowDisk),
            ("recent", Reason::Critical),
            ("open-task", Reason::Critical)
        ],
        "never the busy one"
    );
    set[2].bytes = 3 * GIB;
    assert_eq!(
        picks(&set, 4.5),
        [("cold", Reason::LowDisk)],
        "no longer critical once the cold one is gone"
    );
    set[1].last_used = NOW - GRACE_SECS;
    assert_eq!(picks(&set, 6.0).len(), 2, "the grace period is over");
}

#[test]
fn only_an_exact_on_deletes() {
    for (value, mode) in [
        (None, Mode::Report),
        (Some("on"), Mode::On),
        (Some("off"), Mode::Off),
        (Some("ON"), Mode::Report),
        (Some("true"), Mode::Report),
        (Some(""), Mode::Report),
    ] {
        assert_eq!(Mode::parse(value), mode, "{value:?}");
    }
}

#[test]
fn only_known_session_daemons_may_be_hidden() {
    let known = [(1, "systemd".to_string()), (2, "ssh-agent".to_string())];
    assert!(checks::blocking_hidden(&known).is_none());
    let other = [known[0].clone(), (3, "mystery".to_string())];
    assert_eq!(checks::blocking_hidden(&other).unwrap().0, 3);
}

pub(crate) struct Fixture {
    _dir: tempfile::TempDir,
    root: PathBuf,
    main: PathBuf,
    pub(crate) worktree: PathBuf,
    pub(crate) store: Store,
    _home: Option<std::sync::MutexGuard<'static, ()>>,
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn fake_target(at: &Path) {
    std::fs::create_dir_all(at.join("target/debug/deps")).unwrap();
    std::fs::write(at.join("target/CACHEDIR.TAG"), TAG).unwrap();
    std::fs::write(at.join("target/debug/.cargo-lock"), "").unwrap();
    std::fs::write(at.join("target/debug/deps/lib.rlib"), vec![1u8; 64 * 1024]).unwrap();
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        Self::at(dir, base.join("worktrees"), "aaaa1111")
    }

    /// In the test home's own worktrees folder, for code that looks it up itself.
    pub(crate) fn in_test_home(id: &str) -> Self {
        // A pass covers the whole folder, so only one test may use it at a time.
        static HOME: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let home = HOME.lock().unwrap_or_else(|e| e.into_inner());
        let root = crate::config::worktrees_root();
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let mut fixture = Self::at(tempfile::tempdir().unwrap(), root, id);
        fixture._home = Some(home);
        fake_target(&fixture.worktree);
        fixture
    }

    fn at(dir: tempfile::TempDir, root: PathBuf, id: &str) -> Self {
        let main = dir.path().canonicalize().unwrap().join("repo");
        std::fs::create_dir_all(main.join("src")).unwrap();
        std::fs::create_dir_all(root.join("repo")).unwrap();
        std::fs::write(
            main.join("Cargo.toml"),
            "[package]\nname = \"tiny\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[workspace]\n",
        )
        .unwrap();
        std::fs::write(
            main.join("src/main.rs"),
            "fn main() { std::thread::sleep(std::time::Duration::from_secs(60)); }\n",
        )
        .unwrap();
        std::fs::write(main.join(".gitignore"), "/target\n").unwrap();
        git(&main, &["init", "-q"]);
        git(&main, &["add", "-A"]);
        git(&main, &["commit", "-q", "-m", "base"]);
        let worktree = root.join("repo").join(id);
        git(
            &main,
            &[
                "worktree",
                "add",
                "-q",
                "-b",
                "snippet/a",
                worktree.to_str().unwrap(),
            ],
        );
        let fixture = Self {
            _dir: dir,
            root,
            main,
            worktree,
            store: Store::open_in_memory().unwrap(),
            _home: None,
        };
        fixture.session("s1", "idle", |_| {});
        fixture
    }

    fn faked() -> Self {
        let fixture = Self::new();
        fake_target(&fixture.worktree);
        fixture
    }

    fn session(&self, id: &str, status: &str, edit: impl FnOnce(&mut serde_json::Value)) {
        let workspace = self.worktree.display().to_string();
        let mut state = serde_json::to_value(HarnessState::blank(&workspace, None)).unwrap();
        state["status"] = status.into();
        edit(&mut state);
        self.raw_session(id, status, &state.to_string());
    }

    fn raw_session(&self, id: &str, status: &str, state: &str) {
        self.store
            .with_connection(|conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO sessions
                     (id, workspace_key, workspace, status, created_at, updated_at, state_json)
                     VALUES (?1, 'k', ?2, ?3, '', '', ?4)",
                    rusqlite::params![id, self.worktree.display().to_string(), status, state],
                )
            })
            .unwrap();
    }

    fn with_world<T>(&self, f: impl FnOnce(&World) -> T) -> T {
        self.with_live(HashSet::new(), f)
    }

    fn with_live<T>(&self, live: HashSet<String>, f: impl FnOnce(&World) -> T) -> T {
        f(&World {
            root: self.root.clone(),
            store: &self.store,
            live: &|| Ok(live.clone()),
            // The test host may run processes of ours that no one may inspect.
            processes: &|root| checks::scan_processes(root).map(|(seen, _)| seen),
            now: chrono::Utc::now().timestamp(),
        })
    }

    fn kept(&self) -> String {
        self.with_world(|w| match inventory(w).0.remove(0).state {
            State::Kept(why) => why,
            State::Eligible => "eligible".into(),
        })
    }

    fn remove(&self) -> Result<(), String> {
        self.with_world(|w| reap::remove(w, &self.worktree))
            .map_err(|refusal| refusal.why)
    }

    fn target(&self) -> PathBuf {
        self.worktree.join("target")
    }

    fn cargo(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO"));
        cmd.args(args)
            .arg("--offline")
            .current_dir(&self.worktree)
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CARGO_BUILD_TARGET")
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        cmd
    }

    fn build(&self) {
        assert!(self.cargo(&["build"]).status().unwrap().success());
    }
}

struct Kill(Child);

impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn until(what: &str, mut ready: impl FnMut() -> bool) {
    let start = Instant::now();
    while !ready() {
        assert!(start.elapsed() < Duration::from_secs(20), "never: {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn an_idle_target_is_reported_but_only_on_removes_it() {
    let f = Fixture::faked();
    std::fs::write(f.worktree.join("wip.txt"), "uncommitted").unwrap();
    f.with_world(|w| {
        let report = pass(w, Mode::Report, &disk(4.0));
        assert_eq!(report.reclaimed.len(), 1);
        assert!(report.summary(Mode::Report).contains("nothing removed"));
        assert!(f.target().exists() && !f.root.join(".reap").exists());
        assert!(pass(w, Mode::Off, &disk(4.0)).reclaimed.is_empty());

        let spared = pass(w, Mode::On, &disk(8.0));
        assert!(spared.reclaimed.is_empty() && f.target().exists());
        assert!(spared.kept[0].why.contains("last half hour"));

        let done = pass(w, Mode::On, &disk(4.0));
        assert_eq!(done.reclaimed[0].worktree, "repo/aaaa1111");
        assert!(done.reclaimed[0].bytes >= 64 * 1024);
    });
    assert!(!f.target().exists());
    assert!(f.worktree.join("wip.txt").exists() && f.worktree.join("src/main.rs").exists());
    assert_eq!(std::fs::read_dir(f.root.join(".reap")).unwrap().count(), 1);
}

#[test]
fn a_target_that_is_not_plainly_ours_is_kept() {
    let f = Fixture::faked();
    assert_eq!(f.kept(), "eligible");

    std::fs::remove_file(f.target().join("CACHEDIR.TAG")).unwrap();
    assert!(f.kept().contains("cache tag"));
    std::fs::write(f.target().join("CACHEDIR.TAG"), TAG).unwrap();

    std::fs::write(f.worktree.join(".gitignore"), "").unwrap();
    assert!(f.kept().contains("not git-ignored"));
    std::fs::write(f.worktree.join(".gitignore"), "/target\n").unwrap();

    std::fs::write(f.target().join("kept.txt"), "x").unwrap();
    git(&f.worktree, &["add", "-f", "target/kept.txt"]);
    assert!(f.kept().contains("tracked"), "{}", f.kept());
    git(&f.worktree, &["rm", "-q", "--cached", "target/kept.txt"]);
    assert_eq!(f.kept(), "eligible");

    let elsewhere = f.root.join("moved");
    std::fs::rename(f.target(), &elsewhere).unwrap();
    std::os::unix::fs::symlink(&elsewhere, f.target()).unwrap();
    assert!(f.kept().contains("not a real directory"));
    assert!(f.remove().is_err() && elsewhere.join("debug").exists());
}

#[test]
fn the_main_checkout_is_never_eligible() {
    let f = Fixture::new();
    fake_target(&f.main);
    f.with_world(|w| {
        assert!(inventory(w).0.is_empty());
        assert!(reap::remove(w, &f.main).is_err());
    });
    // Nor a plain clone that happens to sit in the worktrees folder.
    let clone = f.root.join("repo/bbbb2222");
    git(
        &f.root,
        &[
            "clone",
            "-q",
            f.main.to_str().unwrap(),
            clone.to_str().unwrap(),
        ],
    );
    fake_target(&clone);
    f.with_world(|w| assert!(reap::remove(w, &clone).is_err()));
    assert!(f.main.join("target/debug").exists() && clone.join("target/debug").exists());
}

#[test]
fn every_session_in_the_worktree_must_be_provably_quiet() {
    let f = Fixture::faked();
    let check = |why: &str| {
        let kept = f.kept();
        assert!(kept.contains(why), "wanted `{why}`, got `{kept}`");
        assert!(f.remove().is_err() && f.target().exists(), "{why}");
    };
    f.session("s2", "running", |_| {});
    check("mid-turn");
    f.raw_session("s2", "idle", "{not json");
    check("corrupt");
    f.raw_session("s2", "sleeping", "{}");
    check("s2");
    f.session("s2", "idle", |s| s["compacting"] = true.into());
    check("compacting");
    f.session("s2", "idle", |s| {
        s["watches"] = serde_json::json!([
            {"id": "w", "label": "l", "path": "/x", "created_at": ""}
        ]);
    });
    check("watching");
    f.session("s2", "idle", |_| {});
    f.store
        .with_connection(|c| c.execute("UPDATE sessions SET keep_awake = 1 WHERE id = 's2'", []))
        .unwrap();
    check("kept awake");
    f.session("s2", "idle", |_| {});
    assert_eq!(f.kept(), "eligible");

    let live = HashSet::from(["s2".to_string()]);
    f.with_live(live, |w| assert!(reap::remove(w, &f.worktree).is_err()));
    f.with_world(|w| {
        let blind = World {
            live: &|| Err("live sessions are changing".into()),
            processes: w.processes,
            root: w.root.clone(),
            ..*w
        };
        assert!(reap::remove(&blind, &f.worktree).is_err());
        let blind = World {
            processes: &|_| Err("process 7 (x) cannot be inspected".into()),
            root: w.root.clone(),
            ..*w
        };
        assert!(reap::remove(&blind, &f.worktree).is_err());
    });
    assert!(f.target().exists());
}

#[test]
fn background_commands_and_unreadable_records_keep_it() {
    let f = Fixture::faked();
    let dir = crate::bg::bg_dir(&f.worktree);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("bad.json"), "{").unwrap();
    assert!(f.kept().contains("records unreadable"));
    std::fs::remove_file(dir.join("bad.json")).unwrap();

    let sleeper = Kill(Command::new("sleep").arg("60").spawn().unwrap());
    crate::bg::record(&f.worktree, "job1", "sleep", None, sleeper.0.id(), None).unwrap();
    assert!(f.kept().contains("job1"));
    drop(sleeper);
    assert_eq!(f.kept(), "eligible");
}

#[test]
fn cargo_locks_and_running_binaries_keep_a_real_target() {
    let f = Fixture::new();
    f.build();
    assert_eq!(f.kept(), "eligible");

    let locks = checks::cargo_locks(&f.target()).unwrap();
    assert!(!locks.is_empty());
    assert!(
        checks::cargo_locks(&f.target())
            .unwrap_err()
            .contains("lock")
    );
    // A Cargo queued on the lock counts as a build, not as idle.
    std::fs::write(
        f.worktree.join("src/main.rs"),
        "fn main() { std::thread::sleep(std::time::Duration::from_secs(61)); }\n",
    )
    .unwrap();
    let mut waiting = f.cargo(&["build"]).spawn().unwrap();
    until("waiting cargo is seen", || {
        f.remove().unwrap_err().contains("process")
    });
    assert!(waiting.try_wait().unwrap().is_none() && f.target().exists());
    drop(locks);
    assert!(waiting.wait().unwrap().success());

    // Cargo's own output: a binary this process had just written could still be
    // open for writing in another test's fork, and would then refuse to run.
    let running = Kill(
        Command::new(f.target().join("debug/tiny"))
            .current_dir("/")
            .spawn()
            .unwrap(),
    );
    drop(checks::cargo_locks(&f.target()).expect("Cargo's locks are free while a binary runs"));
    assert!(f.remove().unwrap_err().contains("is using it"));
    drop(running);

    f.remove().unwrap();
    assert!(!f.target().exists());
    f.build();
    assert!(f.target().join("debug/tiny").exists());
}

#[tokio::test]
async fn a_shell_and_the_reaper_exclude_each_other_and_the_next_shell_is_told() {
    let f = Fixture::faked();
    let inside = f.worktree.join("src");
    let shell = reap::enter(&f.root, &[&inside]).await;
    assert!(shell.cold_note.is_none());
    let asked = Instant::now();
    assert!(f.remove().unwrap_err().contains("shell command"));
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "the reaper never waits"
    );
    drop(shell);

    f.remove().unwrap();
    let told = reap::enter(&f.root, &[&inside, &f.worktree]).await;
    assert!(told.cold_note.unwrap().contains("starts cold"));
    let again = reap::enter(&f.root, &[&inside]).await;
    assert!(again.cold_note.is_none(), "once");
    let outside = reap::enter(&f.root, &[&f.main]).await;
    assert!(outside.cold_note.is_none());
}

#[test]
fn a_restart_finishes_a_half_done_deletion_and_touches_nothing_else() {
    let f = Fixture::faked();
    let trash = f.with_world(|w| reap::detach(w, &f.worktree)).unwrap();
    assert!(trash.join("debug").exists() && !f.target().exists());
    let foreign = f.root.join(".reap/notes");
    std::fs::create_dir(&foreign).unwrap();
    let outside = f.main.join("src/main.rs");
    std::os::unix::fs::symlink(&f.main, f.root.join(".reap").join("a".repeat(32))).unwrap();

    assert_eq!(recover(&f.root), 1);
    assert!(!trash.exists() && foreign.exists() && outside.exists());
    assert_eq!(recover(&f.root), 0);
}

#[tokio::test]
async fn the_bash_tool_holds_the_gate_and_passes_on_the_cold_note() {
    use crate::tools::Tool;
    let f = Fixture::in_test_home("shell001");
    let ctx = crate::tools::ToolContext::new(&f.worktree).unwrap();
    let bash = |command: &str| {
        let (ctx, command) = (ctx.clone(), command.to_string());
        tokio::spawn(async move {
            let args = serde_json::json!({"command": command, "label": "t"});
            crate::builtins::shell_search::BashTool
                .execute(&ctx, args)
                .await
                .unwrap()
                .value
        })
    };
    let running = bash("touch started; while [ ! -e finish ]; do sleep 0.05; done");
    let started = f.worktree.join("started");
    for _ in 0..200 {
        if started.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(started.exists());
    assert!(f.remove().unwrap_err().contains("shell command"));
    std::fs::write(f.worktree.join("finish"), "").unwrap();
    assert!(running.await.unwrap()["data"].get("build_cache").is_none());

    f.remove().unwrap();
    let told = bash("true").await.unwrap();
    assert!(
        told["data"]["build_cache"]
            .as_str()
            .unwrap()
            .contains("starts cold")
    );
}

#[test]
fn a_git_checkout_inside_the_target_keeps_it() {
    let f = Fixture::faked();
    let nested = f.target().join("debug/review-wt");
    let path = nested.to_str().unwrap();
    git(&f.main, &["worktree", "add", "-q", "--detach", path]);
    std::fs::write(nested.join("wip.txt"), "uncommitted").unwrap();
    assert!(f.kept().contains("git checkout"), "{}", f.kept());
    // Removal checks for itself, not only the inventory before it.
    assert!(f.remove().unwrap_err().contains("git checkout"));
    assert!(nested.join("wip.txt").exists());

    git(&f.main, &["worktree", "remove", "--force", path]);
    git(&f.root, &["clone", "-q", f.main.to_str().unwrap(), path]);
    assert!(f.remove().unwrap_err().contains("git checkout"));
    std::fs::remove_dir_all(&nested).unwrap();
    f.remove().unwrap();
}

#[test]
fn a_process_list_with_a_gap_is_an_error_not_an_empty_list() {
    let dir = tempfile::tempdir().unwrap();
    let proc = dir.path();
    let scan = || checks::scan_proc(proc, Path::new("/nowhere")).map(|(seen, _)| seen.len());
    assert!(scan().unwrap_err().contains("incomplete"), "not even us");

    let own = std::process::id().to_string();
    std::os::unix::fs::symlink(Path::new("/proc").join(&own), proc.join(&own)).unwrap();
    // One that ended while we looked.
    std::os::unix::fs::symlink("/proc/none", proc.join("4000001")).unwrap();
    std::fs::create_dir(proc.join("4000002")).unwrap();
    assert_eq!(scan(), Ok(1));

    std::fs::create_dir_all(proc.join("4000003/comm")).unwrap();
    assert!(scan().unwrap_err().contains("4000003"), "unreadable name");
    std::fs::remove_dir_all(proc.join("4000003")).unwrap();
    std::os::unix::fs::symlink("4000004", proc.join("4000004")).unwrap();
    assert!(scan().unwrap_err().contains("4000004"), "unreadable owner");
}

#[test]
fn losing_sight_of_sessions_midway_counts_as_a_blind_pass() {
    let f = Fixture::faked();
    let looks = std::cell::Cell::new(0);
    f.with_world(|w| {
        let world = World {
            live: &|| {
                looks.set(looks.get() + 1);
                match looks.get() {
                    1 => Ok(HashSet::new()),
                    _ => Err("live sessions are changing".into()),
                }
            },
            root: w.root.clone(),
            ..*w
        };
        let out = pass(&world, Mode::On, &disk(4.0));
        assert!(out.reclaimed.is_empty() && out.blind.is_some());
        assert!(f.target().exists());
        let out = pass(w, Mode::On, &disk(4.0));
        assert!(out.reclaimed.len() == 1 && out.blind.is_none());
    });
}

#[test]
fn a_survey_names_the_owner_of_shared_and_tmp_targets_and_touches_neither() {
    let f = Fixture::faked();
    let seat = |id: &str, dir: &Path, agent: Option<&str>, active: i64| {
        f.store
            .with_connection(|c| {
                c.execute(
                    "INSERT INTO sessions
                     (id, workspace_key, workspace, status, created_at, updated_at,
                      agent_id, last_active)
                     VALUES (?1, 'k', ?2, 'idle', '', '', ?3, ?4)",
                    rusqlite::params![id, dir.display().to_string(), agent, active],
                )
            })
            .unwrap();
    };
    fake_target(&f.main);
    let member = f.main.join("src/member");
    fake_target(&member);
    // Not Cargo's: some other tool's output folder.
    std::fs::create_dir_all(f.main.join("src/target")).unwrap();
    seat("old", &f.main, None, 1);
    seat("new", &member, Some("cadence"), 2);
    // Above every checkout, so it says nothing about who owns them.
    seat("above", f.main.parent().unwrap(), Some("lead"), 3);

    let tmp = f.main.parent().unwrap().join("tmp");
    fake_target(&tmp.join("clone"));
    std::fs::create_dir_all(tmp.join("review-target")).unwrap();
    std::fs::write(tmp.join("review-target/.rustc_info.json"), "{}").unwrap();
    seat("t", &tmp.join("clone"), Some("acra"), 4);

    let found = survey(&f.store, &f.root, Some(&tmp)).unwrap();
    let owners = |set: &[Found]| -> Vec<(PathBuf, Option<String>)> {
        let mut out: Vec<_> = set
            .iter()
            .map(|t| (t.path.clone(), t.owner.clone()))
            .collect();
        out.sort();
        out
    };
    let cadence = Some("cadence".to_string());
    assert_eq!(
        owners(&found.shared),
        [
            (member.join("target"), cadence.clone()),
            (f.main.join("target"), cadence)
        ],
        "worktree targets are the reclaimer's"
    );
    let in_tmp = found.tmp.as_ref().unwrap();
    assert_eq!(
        owners(&in_tmp.targets),
        [
            (tmp.join("clone/target"), Some("acra".into())),
            (tmp.join("review-target"), None)
        ]
    );
    let text = found.summary(NOW);
    assert!(text.contains("report only") && text.contains("owner unknown"));

    // However full the disk, a pass leaves all of them.
    f.with_world(|w| pass(w, Mode::On, &disk(0.0)));
    assert!(!f.target().exists());
    for kept in found.shared.iter().chain(&in_tmp.targets) {
        assert!(kept.path.exists());
    }
}

#[test]
fn a_task_closed_just_now_counts_as_recent_use() {
    let f = Fixture::faked();
    let last_used = || f.with_world(|w| inventory(w).0.remove(0).last_used);
    let written = last_used();
    let closed = chrono::DateTime::from_timestamp(written - 5, 0).unwrap();
    f.store
        .with_connection(|c| {
            c.execute(
                "INSERT INTO tasks (id, title, description, status, created_by_kind,
                     created_by_id, created_at, updated_at, completed_at, thread_id, session_id)
                 VALUES ('t', 't', '', 'done', 'agent', 'a', '', '', ?1, 'task:t', 's1')",
                [closed.to_rfc3339()],
            )
        })
        .unwrap();
    let quiet = f.with_world(|w| {
        let view = checks::View::take(w).unwrap();
        checks::unused(w, &view, &f.worktree).unwrap()
    });
    assert_eq!((quiet.last_used, quiet.open_task), (written - 5, false));
}

#[test]
fn a_target_that_could_not_be_deleted_frees_nothing_and_is_retried() {
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::faked();
    let next = f.root.join("repo/bbbb2222");
    let path = next.to_str().unwrap();
    git(&f.main, &["worktree", "add", "-q", "-b", "snippet/b", path]);
    fake_target(&next);
    let aged = Command::new("find")
        .arg(f.target())
        .args(["-exec", "touch", "-d", "2 hours ago", "{}", "+"])
        .status();
    assert!(aged.unwrap().success());
    // Nothing can be removed from a read-only folder.
    let mode = |dir: &Path, mode| {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(&f.target().join("debug/deps"), 0o500);

    // Small enough that either target alone would end the critical state.
    let disk = Disk {
        total: 1 << 20,
        avail: (1 << 20) / 25,
        ..disk(4.0)
    };
    let out = f.with_world(|w| pass(w, Mode::On, &disk));
    let trash: Vec<PathBuf> = std::fs::read_dir(f.root.join(".reap"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| !p.ends_with("cold"))
        .collect();
    for dir in &trash {
        mode(&dir.join("debug/deps"), 0o700);
    }
    let names =
        |items: &[Item]| -> Vec<String> { items.iter().map(|i| i.worktree.clone()).collect() };
    assert_eq!(names(&out.reclaimed), ["repo/bbbb2222"]);
    assert_eq!(names(&out.kept), ["repo/aaaa1111"]);
    assert!(out.kept[0].why.contains("not deleted"), "{:?}", out.kept);
    assert!(out.blind.is_none() && !next.join("target").exists());

    assert_eq!((trash.len(), recover(&f.root)), (1, 1), "tried again");
    assert!(!trash[0].exists());
}
