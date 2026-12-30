//! One temporary root per unit-test process, for state the tests share or never drop.

use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use tempfile::TempDir;

static ROOT: OnceLock<(u32, TempDir)> = OnceLock::new();

pub(crate) fn root() -> &'static Path {
    let (_, dir) = ROOT.get_or_init(|| {
        let pid = std::process::id();
        let dir = tempfile::Builder::new()
            .prefix(&format!("snippet-test-{pid}-"))
            .tempdir()
            .expect("create test process root");
        // Statics are never dropped, so TempDir alone would leave the root behind.
        assert_eq!(unsafe { libc::atexit(remove_root) }, 0);
        (pid, dir)
    });
    dir.path()
}

/// A fresh directory for a fixture that has nowhere to hold a `TempDir`.
pub(crate) fn fixture_dir() -> PathBuf {
    tempfile::tempdir_in(root())
        .expect("create fixture directory")
        .keep()
}

extern "C" fn remove_root() {
    // A forked child inherits this handler but does not own the root.
    if let Some((owner, dir)) = ROOT.get()
        && *owner == std::process::id()
    {
        let _ = std::fs::remove_dir_all(dir.path());
    }
}

mod tests {
    const OUTCOME: &str = "SNIPPET_TEST_DIRS_CHILD";

    #[test]
    fn process_root_is_gone_after_the_test_process_passes_or_fails() {
        if let Ok(outcome) = std::env::var(OUTCOME) {
            let db = crate::store::default_db_path();
            let _store = crate::store::Store::open_cached(&db).unwrap();
            let home = crate::config::test_snippet_home();
            std::fs::create_dir_all(home.join("agents")).unwrap();
            let lead = crate::test_dirs::fixture_dir();
            std::fs::create_dir_all(crate::coordination::agents_root(&lead).join("a")).unwrap();
            assert!(db.exists());
            assert_eq!(outcome, "pass", "deliberate failure");
            return;
        }
        for (outcome, code) in [("pass", 0), ("fail", 101)] {
            let tmp = tempfile::tempdir().unwrap();
            let bystander = tmp.path().join("snippet-test-1");
            std::fs::create_dir(&bystander).unwrap();
            let run = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", std::thread::current().name().unwrap()])
                .env("TMPDIR", tmp.path())
                .env(OUTCOME, outcome)
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&run.stdout);
            assert_eq!(run.status.code(), Some(code), "{text}");
            assert!(text.contains("running 1 test"), "{text}");
            let left: Vec<_> = std::fs::read_dir(tmp.path())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            assert_eq!(left, [bystander], "left behind after {outcome}");
        }
    }
}
