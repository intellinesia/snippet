//! Stills of web page artifacts: a picture of the top of the page, taken once
//! per version so the app can show what a page looks like without opening it.
//!
//! ```text
//! ~/.snippet/artifacts/<session dir>/<id>/stills/v<N>.jpg       the picture
//! ~/.snippet/artifacts/<session dir>/<id>/stills/v<N>.failed-2  render failed
//! ```
//!
//! Stills sit beside the version folders, never inside them, so a version's
//! stored hash stays the same.
//!
//! The picture is taken by a Chromium-family browser already installed on the
//! machine (Chrome, Chromium, Edge or Brave), run headless with a fresh,
//! throwaway profile. The page is a copy of the version's files, served from a
//! one-off server on 127.0.0.1 that answers only GET for those files and sends
//! a Content-Security-Policy that allows nothing but that server and inline
//! code: no fetch, no other origin, no frames, no forms, no `file:` reads. The
//! browser is also pointed at a proxy that doesn't exist, told that every
//! address but that one server's fails to resolve, and kept from sending
//! WebRTC traffic around the proxy, so nothing leaves the machine, or reaches
//! anything else on it, even if the policy were bypassed or the page sends
//! itself elsewhere. When no browser is found, or the render fails or runs past
//! its time, there is no still and the app keeps the page's icon and name.

use std::collections::HashSet;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// The browser window the page is drawn in, in CSS pixels.
pub const VIEW_WIDTH: u32 = 1280;
pub const VIEW_HEIGHT: u32 = 800;
/// The stored picture's width; its height keeps the window's shape.
const STILL_WIDTH: u32 = 960;
/// How long a page's own code may run (browser virtual time).
const SCRIPT_BUDGET_MS: u32 = 3000;
/// The longest a render may take before the browser is stopped.
const RENDER_TIMEOUT: Duration = Duration::from_secs(20);
/// How much of the end of the browser's error output is kept while it runs.
const STDERR_KEPT: usize = 8 * 1024;
/// What a render's error may quote from it. The page can write there too and
/// fake any log line, so only these exact words are ever passed on.
const BROWSER_FAULTS: &[&str] = &[
    "error while loading shared libraries",
    "No usable sandbox",
    "Running as root without --no-sandbox is not supported",
    "Missing X server or $DISPLAY",
    "No space left on device",
];
const NET_ERRORS: &[&str] = &[
    "net::ERR_ABORTED",
    "net::ERR_ACCESS_DENIED",
    "net::ERR_ADDRESS_UNREACHABLE",
    "net::ERR_BLOCKED_BY_ADMINISTRATOR",
    "net::ERR_BLOCKED_BY_CLIENT",
    "net::ERR_BLOCKED_BY_RESPONSE",
    "net::ERR_CONNECTION_ABORTED",
    "net::ERR_CONNECTION_CLOSED",
    "net::ERR_CONNECTION_FAILED",
    "net::ERR_CONNECTION_REFUSED",
    "net::ERR_CONNECTION_RESET",
    "net::ERR_CONNECTION_TIMED_OUT",
    "net::ERR_EMPTY_RESPONSE",
    "net::ERR_FAILED",
    "net::ERR_HTTP_RESPONSE_CODE_FAILURE",
    "net::ERR_INSUFFICIENT_RESOURCES",
    "net::ERR_INTERNET_DISCONNECTED",
    "net::ERR_INVALID_URL",
    "net::ERR_NAME_NOT_RESOLVED",
    "net::ERR_NETWORK_ACCESS_DENIED",
    "net::ERR_NETWORK_CHANGED",
    "net::ERR_OUT_OF_MEMORY",
    "net::ERR_PROXY_CONNECTION_FAILED",
    "net::ERR_TIMED_OUT",
    "net::ERR_TUNNEL_CONNECTION_FAILED",
    "net::ERR_UNSAFE_PORT",
];

/// What a page may load: only the one-off server's own files and inline code.
pub const STILL_CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline'; \
style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; \
media-src 'self' data: blob:; connect-src 'none'; frame-src 'none'; worker-src 'none'; \
object-src 'none'; form-action 'none'; base-uri 'none'";

fn stills_dir(artifact_dir: &Path) -> PathBuf {
    artifact_dir.join("stills")
}

/// The stored still of version `n`, if one was taken.
pub fn still_path(artifact_dir: &Path, n: u32) -> Option<PathBuf> {
    let p = stills_dir(artifact_dir).join(format!("v{n}.jpg"));
    p.is_file().then_some(p)
}

/// Plain `.failed` markers date from when the browser couldn't reach the page
/// server, so they don't count and those pages get one more try.
fn failed_marker(artifact_dir: &Path, n: u32) -> PathBuf {
    stills_dir(artifact_dir).join(format!("v{n}.failed-2"))
}

fn settled(artifact_dir: &Path, n: u32) -> bool {
    still_path(artifact_dir, n).is_some() || failed_marker(artifact_dir, n).exists()
}

/// Drop the stills of versions that no longer exist.
pub fn prune(artifact_dir: &Path, keep: &[u32]) {
    let Ok(entries) = fs::read_dir(stills_dir(artifact_dir)) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        let n = name
            .strip_prefix('v')
            .and_then(|r| r.split('.').next())
            .and_then(|n| n.parse::<u32>().ok());
        if n.is_some_and(|n| !keep.contains(&n)) {
            let _ = fs::remove_file(e.path());
        }
    }
}

fn in_flight() -> &'static Mutex<HashSet<PathBuf>> {
    static SET: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    SET.get_or_init(Default::default)
}

/// Start taking the still of a version in the background when there is
/// none yet, it hasn't failed before and no render of it is running.
pub fn ensure(artifact_dir: &Path, version_dir: &Path, entry: &str, n: u32) {
    if settled(artifact_dir, n) {
        return;
    }
    let Some(browser) = browser() else {
        return;
    };
    let key = stills_dir(artifact_dir).join(format!("v{n}"));
    if !in_flight().lock().unwrap().insert(key.clone()) {
        return;
    }
    let (artifact_dir, version_dir, entry) = (
        artifact_dir.to_path_buf(),
        version_dir.to_path_buf(),
        entry.to_string(),
    );
    std::thread::spawn(move || {
        let out = stills_dir(&artifact_dir);
        let result = fs::create_dir_all(&out)
            .map_err(|e| e.to_string())
            .and_then(|_| {
                render(
                    &browser,
                    &version_dir,
                    &entry,
                    &out.join(format!("v{n}.jpg")),
                )
            });
        if let Err(e) = result {
            eprintln!("[page-still] v{n} of {}: {e}", artifact_dir.display());
            let _ = fs::write(failed_marker(&artifact_dir, n), e);
        }
        in_flight().lock().unwrap().remove(&key);
    });
}

/// Where a Chromium-family browser lives on this machine, if anywhere.
/// `SNIPPET_BROWSER` names one to use instead; set it empty to turn stills off.
pub fn browser() -> Option<PathBuf> {
    static FOUND: OnceLock<Option<PathBuf>> = OnceLock::new();
    // Unit tests don't start a real browser unless one is named.
    if cfg!(test) && std::env::var_os("SNIPPET_BROWSER").is_none() {
        return None;
    }
    FOUND.get_or_init(find_browser).clone()
}

fn find_browser() -> Option<PathBuf> {
    if let Some(v) = std::env::var_os("SNIPPET_BROWSER") {
        let p = PathBuf::from(v);
        return (!p.as_os_str().is_empty() && p.is_file()).then_some(p);
    }
    let apps = [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
        "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
        "/Applications/Brave Browser.app/Contents/MacOS/Brave Browser",
    ];
    for a in apps {
        let p = PathBuf::from(a);
        if p.is_file() {
            return Some(p);
        }
        if let Some(home) = std::env::var_os("HOME") {
            let p = PathBuf::from(home).join(a.trim_start_matches('/'));
            if p.is_file() {
                return Some(p);
            }
        }
    }
    let names = [
        "google-chrome",
        "google-chrome-stable",
        "chromium",
        "chromium-browser",
        "microsoft-edge",
        "microsoft-edge-stable",
        "brave-browser",
    ];
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        for n in names {
            let p = dir.join(n);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

/// The browser's flags: headless, a throwaway profile, nothing reachable but
/// the one-off server on `port`.
pub fn browser_args(profile: &Path, shot: &Path, port: u16, url: &str) -> Vec<String> {
    let mut args: Vec<String> = [
        "--headless=new",
        "--disable-gpu",
        "--hide-scrollbars",
        "--mute-audio",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-extensions",
        "--disable-sync",
        "--disable-background-networking",
        "--disable-component-update",
        "--disable-default-apps",
        "--disable-domain-reliability",
        "--disable-client-side-phishing-detection",
        "--disable-breakpad",
        "--no-pings",
        "--metrics-recording-only",
        "--deny-permission-prompts",
        "--block-new-web-contents",
        // Otherwise Chrome can wait for the desktop keyring to be unlocked.
        "--password-store=basic",
        // Anything that isn't the one-off server goes to a proxy that isn't
        // there.
        "--proxy-server=http://127.0.0.1:9",
        // WebRTC ignores that proxy. Chrome obeys only the first of these and
        // headless shells only the second.
        "--webrtc-ip-handling-policy=disable_non_proxied_udp",
        "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    // The first matching rule wins. EXCLUDE can't name a port, so it would let
    // a page reach every other server on this machine.
    args.push(format!(
        "--host-resolver-rules=MAP 127.0.0.1:{port} 127.0.0.1:{port} , MAP * ^NOTFOUND"
    ));
    args.push(format!("--user-data-dir={}", profile.display()));
    args.push(format!("--window-size={VIEW_WIDTH},{VIEW_HEIGHT}"));
    args.push(format!("--virtual-time-budget={SCRIPT_BUDGET_MS}"));
    args.push(format!("--screenshot={}", shot.display()));
    args.push(url.to_string());
    args
}

/// The end of a browser's error output, read as it runs so it never blocks.
struct StderrTail {
    kept: Arc<Mutex<Vec<u8>>>,
    thread: std::thread::JoinHandle<()>,
}

impl StderrTail {
    fn read(mut from: impl Read + Send + 'static) -> Self {
        let kept = Arc::new(Mutex::new(Vec::new()));
        let sink = kept.clone();
        let thread = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = from.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let mut kept = sink.lock().unwrap();
                kept.extend_from_slice(&buf[..n]);
                let over = kept.len().saturating_sub(STDERR_KEPT);
                kept.drain(..over);
            }
        });
        Self { kept, thread }
    }

    /// `what`, followed by the known faults the browser last named, if any.
    fn explain(self, what: String) -> String {
        // A helper process can outlive the browser and hold the pipe open, so
        // the wait for its end is short.
        let started = Instant::now();
        while !self.thread.is_finished() && started.elapsed() < Duration::from_millis(500) {
            std::thread::sleep(Duration::from_millis(10));
        }
        let faults = known_faults(&self.kept.lock().unwrap());
        if faults.is_empty() {
            what
        } else {
            format!("{what}: {}", faults.join(", "))
        }
    }
}

/// The last three different known faults in a browser's error output, in order.
fn known_faults(raw: &[u8]) -> Vec<&'static str> {
    let text = String::from_utf8_lossy(raw);
    let mut found: Vec<(usize, &'static str)> = BROWSER_FAULTS
        .iter()
        .filter_map(|f| Some((text.rfind(f)?, *f)))
        .collect();
    for (at, _) in text.match_indices("net::ERR_") {
        let code = &text[at + "net::".len()..];
        let end = code
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(code.len());
        let known = NET_ERRORS
            .iter()
            .find(|e| e.strip_prefix("net::") == Some(&code[..end]));
        found.push((at, known.copied().unwrap_or("another net error")));
    }
    found.sort_unstable();
    let mut last = Vec::new();
    for (_, fault) in found.into_iter().rev() {
        if last.len() < 3 && !last.contains(&fault) {
            last.push(fault);
        }
    }
    last.reverse();
    last
}

/// Take the still: copy the version, serve the copy, run the browser, scale
/// the picture and store it at `out` as JPEG.
pub fn render(browser: &Path, version_dir: &Path, entry: &str, out: &Path) -> Result<(), String> {
    render_within(browser, version_dir, entry, out, RENDER_TIMEOUT)
}

fn render_within(
    browser: &Path,
    version_dir: &Path,
    entry: &str,
    out: &Path,
    limit: Duration,
) -> Result<(), String> {
    let work = tempfile::tempdir().map_err(|e| format!("work folder: {e}"))?;
    let site = work.path().join("site");
    copy_tree(version_dir, &site).map_err(|e| format!("copy page: {e}"))?;
    let profile = work.path().join("profile");
    fs::create_dir_all(&profile).map_err(|e| e.to_string())?;
    let shot = work.path().join("shot.png");

    let server = PageServer::start(&site)?;
    let entry_url = entry
        .split('/')
        .map(|p| {
            p.replace('%', "%25")
                .replace(' ', "%20")
                .replace('#', "%23")
                .replace('?', "%3F")
        })
        .collect::<Vec<_>>()
        .join("/");
    let url = format!("http://127.0.0.1:{}/{entry_url}", server.port);

    let mut child = Command::new(browser)
        .args(browser_args(&profile, &shot, server.port, &url))
        .current_dir(work.path())
        .env("HOME", work.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("start browser: {e}"))?;
    let stderr = StderrTail::read(child.stderr.take().ok_or("browser output: no pipe")?);
    let started = Instant::now();
    let status = loop {
        if let Some(s) = child.try_wait().map_err(|e| e.to_string())? {
            break s;
        }
        if started.elapsed() > limit {
            let _ = child.kill();
            let _ = child.wait();
            server.stop();
            return Err(stderr.explain("the browser took too long".into()));
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    server.stop();
    if !shot.is_file() {
        return Err(stderr.explain(format!("the browser made no picture ({status})")));
    }
    let img = image::open(&shot).map_err(|e| format!("read picture: {e}"))?;
    let h = STILL_WIDTH * img.height() / img.width().max(1);
    let small = img
        .resize_exact(STILL_WIDTH, h.max(1), image::imageops::FilterType::Triangle)
        .to_rgb8();
    let staged = out.with_extension("jpg.part");
    small
        .save_with_format(&staged, image::ImageFormat::Jpeg)
        .map_err(|e| format!("save picture: {e}"))?;
    fs::rename(&staged, out).map_err(|e| format!("store picture: {e}"))?;
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> std::io::Result<()> {
    fs::create_dir_all(to)?;
    for e in fs::read_dir(from)? {
        let e = e?;
        let t = e.file_type()?;
        let dest = to.join(e.file_name());
        // Links are left out, so the copy can't point anywhere else.
        if t.is_dir() {
            copy_tree(&e.path(), &dest)?;
        } else if t.is_file() {
            fs::copy(e.path(), dest)?;
        }
    }
    Ok(())
}

/// A server on 127.0.0.1 for one render: GET only, files under `root` only,
/// each answer with [`STILL_CSP`].
pub struct PageServer {
    pub port: u16,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl PageServer {
    pub fn start(root: &Path) -> Result<Self, String> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| format!("page server: {e}"))?;
        let port = listener.local_addr().map_err(|e| e.to_string())?.port();
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        let stop = Arc::new(AtomicBool::new(false));
        let root = root
            .canonicalize()
            .map_err(|e| format!("page folder: {e}"))?;
        let flag = stop.clone();
        let thread = std::thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let root = root.clone();
                        std::thread::spawn(move || {
                            let _ = answer(stream, &root);
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Ok(Self {
            port,
            stop,
            thread: Some(thread),
        })
    }

    pub fn stop(mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for PageServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn percent_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hex = std::str::from_utf8(b.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The file a request path names under `root`, or None when it isn't one.
pub fn resolve(root: &Path, target: &str) -> Option<PathBuf> {
    let path = target.split(['?', '#']).next()?;
    let path = percent_decode(path.strip_prefix('/')?)?;
    if path
        .split('/')
        .any(|p| p == ".." || p == "." || p.starts_with('.') || p.contains('\\'))
    {
        return None;
    }
    let mut p = root.join(&path);
    if p.is_dir() {
        p = p.join("index.html");
    }
    let canonical = p.canonicalize().ok()?;
    (canonical.starts_with(root) && canonical.is_file()).then_some(canonical)
}

fn answer(stream: TcpStream, root: &Path) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    // Read the rest of the request head; nothing in it matters.
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h)? == 0 || h == "\r\n" || h == "\n" {
            break;
        }
    }
    let mut parts = line.split_whitespace();
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    let mut stream = stream;
    let found = (method == "GET").then(|| resolve(root, target)).flatten();
    let Some(file) = found else {
        let status = if method == "GET" {
            "404 Not Found"
        } else {
            "405 Method Not Allowed"
        };
        return write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nContent-Security-Policy: {STILL_CSP}\r\nConnection: close\r\n\r\n"
        );
    };
    let mut body = Vec::new();
    fs::File::open(&file)?.read_to_end(&mut body)?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nContent-Length: {}\r\nContent-Security-Policy: {STILL_CSP}\r\nX-Content-Type-Options: nosniff\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        crate::artifacts::content_type(&file),
        body.len()
    )?;
    stream.write_all(&body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(port: u16, path: &str, method: &str) -> String {
        let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
        write!(s, "{method} {path} HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        out
    }

    #[test]
    fn the_page_server_serves_only_the_copied_files_with_the_policy() {
        let dir = tempfile::tempdir().unwrap();
        let site = dir.path().join("site");
        fs::create_dir_all(site.join("css")).unwrap();
        fs::write(site.join("index.html"), "<h1>hi</h1>").unwrap();
        fs::write(site.join("css/a.css"), "h1{}").unwrap();
        fs::write(dir.path().join("secret.txt"), "no").unwrap();
        fs::write(site.join(".hidden"), "no").unwrap();
        let server = PageServer::start(&site).unwrap();
        let page = get(server.port, "/", "GET");
        assert!(page.starts_with("HTTP/1.1 200"), "{page}");
        assert!(page.contains("<h1>hi</h1>"));
        assert!(page.contains(&format!("Content-Security-Policy: {STILL_CSP}")));
        assert!(get(server.port, "/css/a.css", "GET").starts_with("HTTP/1.1 200"));
        for bad in [
            "/../secret.txt",
            "/%2e%2e/secret.txt",
            "/.hidden",
            "/nope.html",
        ] {
            assert!(
                get(server.port, bad, "GET").starts_with("HTTP/1.1 404"),
                "{bad}"
            );
        }
        assert!(get(server.port, "/", "POST").starts_with("HTTP/1.1 405"));
        server.stop();
    }

    #[test]
    fn the_policy_blocks_other_origins_requests_frames_and_forms() {
        for rule in [
            "connect-src 'none'",
            "frame-src 'none'",
            "form-action 'none'",
            "object-src 'none'",
            "worker-src 'none'",
            "base-uri 'none'",
        ] {
            assert!(STILL_CSP.contains(rule), "{rule}");
        }
        assert!(!STILL_CSP.contains("file:"));
        assert!(!STILL_CSP.contains("http"));
        assert!(!STILL_CSP.contains('*'));
    }

    #[test]
    fn the_browser_gets_a_dead_proxy_no_name_lookups_and_a_throwaway_profile() {
        let args = browser_args(
            Path::new("/p"),
            Path::new("/s.png"),
            4321,
            "http://127.0.0.1:4321/",
        );
        for a in [
            "--headless=new",
            "--proxy-server=http://127.0.0.1:9",
            "--host-resolver-rules=MAP 127.0.0.1:4321 127.0.0.1:4321 , MAP * ^NOTFOUND",
            "--webrtc-ip-handling-policy=disable_non_proxied_udp",
            "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
            "--user-data-dir=/p",
            "--block-new-web-contents",
            "--password-store=basic",
            "--disable-extensions",
        ] {
            assert!(args.iter().any(|x| x == a), "{a}");
        }
        assert!(!args.iter().any(|x| x.contains("no-sandbox")));
        assert!(!args.iter().any(|x| x.contains("file-access")));
        assert_eq!(args.last().unwrap(), "http://127.0.0.1:4321/");
    }

    #[test]
    fn a_fake_browser_makes_a_stored_still_and_a_failed_one_leaves_none() {
        let dir = tempfile::tempdir().unwrap();
        let version = dir.path().join("v1");
        fs::create_dir_all(&version).unwrap();
        fs::write(version.join("index.html"), "<p>x</p>").unwrap();
        // A stand-in browser that writes a picture where --screenshot says.
        let png = dir.path().join("pic.png");
        image::RgbImage::from_pixel(1280, 800, image::Rgb([10, 200, 30]))
            .save(&png)
            .unwrap();
        let fake = dir.path().join("browser.sh");
        fs::write(
            &fake,
            format!(
                "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in --screenshot=*) cp '{}' \"${{a#--screenshot=}}\";; esac; done\n",
                png.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let out = dir.path().join("v1.jpg");
        render(&fake, &version, "index.html", &out).unwrap();
        let still = image::open(&out).unwrap();
        assert_eq!((still.width(), still.height()), (960, 600));

        let none = dir.path().join("none.sh");
        fs::write(&none, "#!/bin/sh\nexit 1\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&none, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let out2 = dir.path().join("v2.jpg");
        assert!(render(&none, &version, "index.html", &out2).is_err());
        assert!(!out2.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_render_says_what_the_browser_said() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let version = dir.path().join("v1");
        fs::create_dir_all(&version).unwrap();
        fs::write(version.join("index.html"), "<p>x</p>").unwrap();
        let out = dir.path().join("v1.jpg");
        let run = |script: &str| {
            let fake = dir.path().join("browser.sh");
            fs::write(&fake, format!("#!/bin/sh\n{script}\n")).unwrap();
            fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
            render_within(&fake, &version, "index.html", &out, Duration::from_secs(1)).unwrap_err()
        };
        let e = run("echo 'Page load failed: net::ERR_FAILED' >&2");
        assert!(e.starts_with("the browser made no picture"), "{e}");
        assert!(e.ends_with("): net::ERR_FAILED"), "{e}");
        // The sleep keeps the pipe open after the shell is stopped.
        let started = Instant::now();
        let e = run("echo 'FATAL: No usable sandbox! page words' >&2; sleep 6; :");
        assert_eq!(e, "the browser took too long: No usable sandbox");
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_render_error_names_known_faults_and_never_the_pages_words() {
        let explain = |log: String| {
            let tail = StderrTail::read(std::io::Cursor::new(log.into_bytes()));
            let kept = tail.kept.clone();
            let e = tail.explain("failed".into());
            assert!(kept.lock().unwrap().len() <= STDERR_KEPT);
            e
        };
        let noise = "é dbus noise\n".repeat(STDERR_KEPT);
        let fault = "Page load failed: net::ERR_FAILED\n";
        // A page's message can fake a log header on its next line.
        let faked = "[1:1:INFO:CONSOLE:3] \"a\n[1:1:ERROR:a.cc:1] private page text\", source: x\n";
        let long = format!(
            "[1:1:INFO:CONSOLE:3] \"{}\n[1:1:ERROR:a.cc:1] private page text\"\n",
            "private ".repeat(STDERR_KEPT)
        );
        assert_eq!(explain(faked.into()), "failed");
        assert_eq!(explain(long.clone()), "failed");
        assert_eq!(explain(noise.clone()), "failed");
        for before in [faked, &long, &noise] {
            assert_eq!(
                explain(format!("{before}{fault}")),
                "failed: net::ERR_FAILED"
            );
        }
        assert_eq!(
            explain("net::ERR_PRIVATE_WORDS net::ERR_FAILED_PRIVATELY".into()),
            "failed: another net error"
        );
        assert_eq!(
            explain(
                "net::ERR_ABORTED net::ERR_FAILED net::ERR_TIMED_OUT net::ERR_FAILED net::ERR_INVALID_URL"
                    .into()
            ),
            "failed: net::ERR_TIMED_OUT, net::ERR_FAILED, net::ERR_INVALID_URL"
        );
    }

    #[test]
    fn a_failure_from_before_the_page_server_was_reachable_is_tried_once_more() {
        let dir = tempfile::tempdir().unwrap();
        let s = stills_dir(dir.path());
        fs::create_dir_all(&s).unwrap();
        fs::write(s.join("v1.failed"), "x").unwrap();
        assert!(!settled(dir.path(), 1));
        fs::write(failed_marker(dir.path(), 1), "x").unwrap();
        assert!(settled(dir.path(), 1));
        prune(dir.path(), &[2]);
        assert_eq!(fs::read_dir(&s).unwrap().count(), 0);
    }

    #[test]
    fn a_real_browser_draws_the_page_when_one_is_installed() {
        let Some(browser) = find_browser() else {
            eprintln!("no Chromium-family browser here; skipped");
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let version = dir.path().join("v1");
        fs::create_dir_all(&version).unwrap();
        fs::write(
            version.join("style.css"),
            "body{margin:0;background:#d02020}",
        )
        .unwrap();
        // The page also tries to reach the network and a local file; neither
        // may stop the picture.
        fs::write(
            version.join("index.html"),
            "<!doctype html><link rel=stylesheet href=style.css>\
             <img src='https://example.com/a.png'><img src='file:///etc/hostname'>\
             <script>fetch('https://example.com/').catch(()=>{});</script>",
        )
        .unwrap();
        let out = dir.path().join("v1.jpg");
        render(&browser, &version, "index.html", &out).unwrap();
        let still = image::open(&out).unwrap().to_rgb8();
        let p = still.get_pixel(480, 300);
        assert!(is_red(p.0), "{p:?}");
    }

    /// The colour at the middle of the still of a red page with `html` in it.
    fn middle_of_still(browser: &Path, html: &str) -> Result<[u8; 3], String> {
        let dir = tempfile::tempdir().unwrap();
        let version = dir.path().join("v1");
        fs::create_dir_all(&version).unwrap();
        let page = format!("<!doctype html><body style='margin:0;background:#d02020'>{html}");
        fs::write(version.join("index.html"), page).unwrap();
        let out = dir.path().join("v1.jpg");
        render(browser, &version, "index.html", &out)?;
        Ok(image::open(&out).unwrap().to_rgb8().get_pixel(480, 300).0)
    }

    fn is_red(p: [u8; 3]) -> bool {
        p[0] > 150 && p[1] < 90 && p[2] < 90
    }

    #[test]
    fn a_page_cannot_send_a_real_browser_to_another_local_server() {
        let Some(browser) = find_browser() else {
            eprintln!("no Chromium-family browser here; skipped");
            return;
        };
        let other = TcpListener::bind("127.0.0.1:0").unwrap();
        other.set_nonblocking(true).unwrap();
        let url = format!("http://{}/x?q=secret", other.local_addr().unwrap());
        for html in [
            format!("<script>location='{url}'</script>"),
            format!("<meta http-equiv=refresh content='0;url={url}'>"),
        ] {
            let middle = middle_of_still(&browser, &html);
            assert!(other.accept().is_err(), "reached by {html}");
            // Still red, or a browser that broke, would prove nothing.
            match middle {
                Ok(p) => assert!(!is_red(p), "never left: {html}"),
                Err(e) => assert!(e.contains("net::ERR_"), "{e}"),
            }
        }
    }

    #[test]
    fn a_page_cannot_send_webrtc_packets_from_a_real_browser() {
        let Some(browser) = find_browser() else {
            eprintln!("no Chromium-family browser here; skipped");
            return;
        };
        let stun = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        stun.set_nonblocking(true).unwrap();
        // The timers keep the page open long enough for packets to be sent.
        let html = format!(
            "<script>const p=new RTCPeerConnection({{iceServers:[{{urls:'stun:{}'}}]}});\
             p.createDataChannel('x');\
             p.createOffer().then(o=>p.setLocalDescription(o)).then(()=>{{\
             document.body.style.background='#2020d0'}});\
             let n=0;(function hold(){{let x=0;for(let i=0;i<3e7;i++)x+=i;\
             if(n++<25)setTimeout(hold,100)}})();</script>",
            stun.local_addr().unwrap()
        );
        let middle = middle_of_still(&browser, &html).unwrap();
        assert!(middle[2] > 150 && middle[0] < 90, "never ran: {middle:?}");
        assert!(stun.recv_from(&mut [0; 64]).is_err(), "a packet got out");
    }

    #[test]
    fn stills_of_removed_versions_are_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let s = stills_dir(dir.path());
        fs::create_dir_all(&s).unwrap();
        for f in ["v1.jpg", "v2.failed", "v3.jpg"] {
            fs::write(s.join(f), "x").unwrap();
        }
        prune(dir.path(), &[3]);
        assert!(!s.join("v1.jpg").exists());
        assert!(!s.join("v2.failed").exists());
        assert!(s.join("v3.jpg").exists());
        assert_eq!(still_path(dir.path(), 3), Some(s.join("v3.jpg")));
    }
}
