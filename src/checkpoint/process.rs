//! Cancellation follows the blocking job, not a workspace (which sessions can share).
use std::io::{self, Read, Seek};
use std::process::{Command, Output, Stdio};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

static STOPPING: AtomicBool = AtomicBool::new(false);
static JOBS: Mutex<Vec<Weak<Job>>> = Mutex::new(Vec::new());
struct Job {
    session: Option<String>,
    cancelled: AtomicBool,
}

tokio::task_local! { static CURRENT: Arc<Job>; }

pub(crate) fn shutdown() {
    STOPPING.store(true, Ordering::Release);
}

pub(crate) fn cancel_session(id: &str) {
    for job in JOBS.lock().unwrap().iter().filter_map(Weak::upgrade) {
        if job.session.as_deref() == Some(id) {
            job.cancelled.store(true, Ordering::Release);
        }
    }
}

fn cancelled() -> bool {
    STOPPING.load(Ordering::Acquire)
        || CURRENT
            .try_with(|j| j.cancelled.load(Ordering::Acquire))
            .unwrap_or(false)
}

struct CancelOnDrop(Arc<Job>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancelled.store(true, Ordering::Release);
    }
}

// Start immediately, even if the first await is after a model call.
pub(crate) fn spawn<T: Send + 'static>(
    session: Option<String>,
    f: impl FnOnce() -> T + Send + 'static,
) -> futures_util::future::BoxFuture<'static, Result<T, tokio::task::JoinError>> {
    let job = Arc::new(Job {
        session,
        cancelled: AtomicBool::new(false),
    });
    {
        let mut jobs = JOBS.lock().unwrap();
        jobs.retain(|j| j.strong_count() > 0);
        jobs.push(Arc::downgrade(&job));
    }
    let guard = CancelOnDrop(job.clone());
    let handle = tokio::task::spawn_blocking(move || CURRENT.sync_scope(job, f));
    Box::pin(async move {
        let _guard = guard;
        handle.await
    })
}

pub(crate) fn run(command: &mut Command) -> Result<Output, String> {
    bounded(command, Duration::from_secs(60)).map_err(|e| e.to_string())
}

fn bounded(command: &mut Command, timeout: Duration) -> io::Result<Output> {
    if cancelled() {
        return Err(io::Error::other("checkpoint cancelled"));
    }
    // Pipes can fill before wait or stay open in a helper after Git exits.
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command
        .stdin(Stdio::null())
        .stdout(stdout.try_clone()?)
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let start = Instant::now();
    let status = loop {
        let error = match child.try_wait() {
            Ok(Some(status)) => break status,
            Err(e) if e.raw_os_error() == Some(libc::ECHILD) => return Err(e),
            Err(e) => e,
            Ok(None) if cancelled() => io::Error::other("checkpoint cancelled"),
            Ok(None) if start.elapsed() >= timeout => {
                io::Error::new(io::ErrorKind::TimedOut, "checkpoint git timed out")
            }
            Ok(None) => {
                std::thread::sleep(Duration::from_millis(5));
                continue;
            }
        };
        // Only this child owns the new group; never signal a reaped (reusable) PID.
        #[cfg(unix)]
        unsafe {
            // Git handles TERM by rolling back its lockfiles. Keep the leader unreaped until escalation.
            libc::killpg(child.id() as i32, libc::SIGTERM);
            std::thread::sleep(Duration::from_millis(100));
            libc::killpg(child.id() as i32, libc::SIGKILL);
        }
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    };
    let read = |file: &mut std::fs::File| -> io::Result<Vec<u8>> {
        file.rewind()?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;
        Ok(data)
    };
    Ok(Output {
        status,
        stdout: read(&mut stdout)?,
        stderr: read(&mut stderr)?,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn timeout_stops_the_whole_group() {
        let tmp = tempfile::tempdir().unwrap();
        let error = bounded(
            Command::new("sh")
                .current_dir(tmp.path())
                .args(["-c", "(sleep 0.4; touch escaped) & wait"]),
            Duration::from_millis(150),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        std::thread::sleep(Duration::from_millis(500));
        assert!(!tmp.path().join("escaped").exists());
    }

    #[tokio::test]
    async fn stop_and_dropped_future_cancel_only_owned_jobs() {
        for stop in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().to_owned();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let job = spawn(Some("test-owner".into()), move || {
                let result = run(Command::new("sh")
                    .current_dir(path)
                    .args(["-c", "echo $$ > ready; exec sleep 5"]));
                tx.send(result).unwrap();
            });
            let pid = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if let Some(pid) = std::fs::read_to_string(tmp.path().join("ready"))
                        .ok()
                        .and_then(|s| s.trim().parse::<i32>().ok())
                    {
                        break pid;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            cancel_session("other");
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
            if stop {
                cancel_session("test-owner");
            } else {
                drop(job);
            }
            let result = tokio::time::timeout(Duration::from_secs(1), rx)
                .await
                .unwrap()
                .unwrap();
            assert!(result.unwrap_err().contains("cancelled"));
            assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        }
    }
}
