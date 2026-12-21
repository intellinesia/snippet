//! Link previews: a link posted in chat is fetched once, here on the machine,
//! and its title, summary and a small copy of its picture are kept on disk.
//! Desktop and phone both ask for the kept preview, so a page is never
//! fetched twice and the picture never loads from the site again.
//!
//! Safety: only http and https; the host must resolve to a public address
//! (loopback, private, link-local and similar ranges are refused, and the
//! request is pinned to the address that was checked); redirects are followed
//! by hand, at most three, each one checked the same way; no cookies; bodies
//! are capped; a site that blocks the fetch or gives nothing back is kept as
//! an empty preview, so the app shows a plain domain card and never retries.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

use axum::extract::Query;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Shared, api_error};

const MAX_HTML: usize = 1024 * 1024;
const MAX_IMAGE: usize = 6 * 1024 * 1024;
const MAX_REDIRECTS: usize = 3;
/// The kept picture's longest side, in pixels.
const IMAGE_EDGE: u32 = 480;

pub fn router() -> Router<Shared> {
    Router::new().route("/link-preview", get(preview))
}

#[derive(Deserialize)]
struct PreviewQuery {
    url: String,
}

/// What the app shows. Empty fields mean the site gave nothing usable.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct LinkPreview {
    pub url: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub site: String,
    /// A small JPEG, base64, when the page names a picture.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub image: String,
    #[serde(default)]
    pub image_width: u32,
    #[serde(default)]
    pub image_height: u32,
    /// Unix seconds when it was fetched.
    #[serde(default)]
    pub fetched_at: i64,
}

async fn preview(Query(q): Query<PreviewQuery>) -> Response {
    let url = q.url.trim().to_string();
    let Ok(parsed) = reqwest::Url::parse(&url) else {
        return api_error(StatusCode::BAD_REQUEST, "not a link");
    };
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return api_error(StatusCode::BAD_REQUEST, "only http and https links");
    }
    if let Some(kept) = read_kept(&url).await {
        return Json(kept).into_response();
    }
    let fresh = fetch_preview(&parsed).await.unwrap_or_else(|| LinkPreview {
        url: url.clone(),
        site: host_label(&parsed),
        ..Default::default()
    });
    let kept = LinkPreview {
        url: url.clone(),
        fetched_at: chrono_now(),
        ..fresh
    };
    write_kept(&url, &kept).await;
    Json(kept).into_response()
}

fn chrono_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn store_dir() -> PathBuf {
    crate::config::snippet_home().join("link_previews")
}

fn key(url: &str) -> String {
    let mut h = Sha256::new();
    h.update(url.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

async fn read_kept(url: &str) -> Option<LinkPreview> {
    let path = store_dir().join(format!("{}.json", key(url)));
    let bytes = tokio::fs::read(path).await.ok()?;
    serde_json::from_slice(&bytes).ok()
}

async fn write_kept(url: &str, p: &LinkPreview) {
    let dir = store_dir();
    if tokio::fs::create_dir_all(&dir).await.is_err() {
        return;
    }
    if let Ok(bytes) = serde_json::to_vec(p) {
        let path = dir.join(format!("{}.json", key(url)));
        let tmp = dir.join(format!("{}.json.tmp", key(url)));
        if tokio::fs::write(&tmp, bytes).await.is_ok() {
            let _ = tokio::fs::rename(tmp, path).await;
        }
    }
}

fn host_label(u: &reqwest::Url) -> String {
    u.host_str()
        .unwrap_or_default()
        .trim_start_matches("www.")
        .to_string()
}

/// A public address: not loopback, private, link-local, shared, documentation,
/// multicast, unspecified or the like.
pub(crate) fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            !(v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || o[0] == 0
                || (o[0] == 100 && (64..128).contains(&o[1])) // shared, CGNAT
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || (o[0] == 198 && (18..20).contains(&o[1]))
                || o[0] >= 240)
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public(IpAddr::V4(v4));
            }
            let s = v6.segments();
            !(v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (s[0] & 0xfe00) == 0xfc00 // unique local
                || (s[0] & 0xffc0) == 0xfe80 // link local
                || (s[0] == 0x2001 && s[1] == 0x0db8)) // documentation
        }
    }
}

/// Resolve the host and keep only a public address to pin the request to.
async fn public_addr(u: &reqwest::Url) -> Option<SocketAddr> {
    let host = u.host_str()?;
    let port = u.port_or_known_default()?;
    if let Ok(ip) = host
        .trim_matches(|c| c == '[' || c == ']')
        .parse::<IpAddr>()
    {
        return is_public(ip).then(|| SocketAddr::new(ip, port));
    }
    let addrs: Vec<SocketAddr> = tokio::time::timeout(
        Duration::from_secs(4),
        tokio::net::lookup_host((host, port)),
    )
    .await
    .ok()?
    .ok()?
    .collect();
    // Every answer must be public, so a mixed answer cannot be used to
    // reach a private address.
    if addrs.is_empty() || addrs.iter().any(|a| !is_public(a.ip())) {
        return None;
    }
    addrs.first().copied()
}

/// One GET, pinned to a checked address, redirects followed by hand.
async fn get_capped(
    start: &reqwest::Url,
    cap: usize,
    accept: &str,
) -> Option<(reqwest::Url, Vec<u8>, String)> {
    let mut url = start.clone();
    for _ in 0..=MAX_REDIRECTS {
        if !matches!(url.scheme(), "http" | "https") {
            return None;
        }
        let addr = public_addr(&url).await?;
        let host = url.host_str()?.to_string();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            // Straight to the checked address: a proxy would resolve the
            // host again and could reach a private one.
            .no_proxy()
            .timeout(Duration::from_secs(8))
            .connect_timeout(Duration::from_secs(4))
            .resolve(&host, addr)
            .user_agent("Mozilla/5.0 (compatible; SnippetLinkPreview/1.0)")
            .build()
            .ok()?;
        let mut resp = client
            .get(url.clone())
            .header(reqwest::header::ACCEPT, accept)
            .send()
            .await
            .ok()?;
        if resp.status().is_redirection() {
            let next = resp
                .headers()
                .get(reqwest::header::LOCATION)?
                .to_str()
                .ok()?;
            url = url.join(next).ok()?;
            continue;
        }
        if !resp.status().is_success() {
            return None;
        }
        let kind = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_ascii_lowercase();
        let mut body = Vec::new();
        while let Ok(Some(chunk)) = resp.chunk().await {
            body.extend_from_slice(&chunk);
            if body.len() > cap {
                if kind.contains("html") {
                    // The head is all a preview needs.
                    body.truncate(cap);
                    break;
                }
                return None;
            }
        }
        return Some((url, body, kind));
    }
    None
}

async fn fetch_preview(url: &reqwest::Url) -> Option<LinkPreview> {
    let (final_url, body, kind) =
        get_capped(url, MAX_HTML, "text/html,application/xhtml+xml").await?;
    let site_fallback = host_label(&final_url);
    // A link straight to a picture previews as that picture.
    if kind.starts_with("image/") {
        let (image, w, h) = shrink(&body).unwrap_or_default();
        return Some(LinkPreview {
            url: url.to_string(),
            site: site_fallback,
            image,
            image_width: w,
            image_height: h,
            ..Default::default()
        });
    }
    if !kind.contains("html") {
        return None;
    }
    let html = String::from_utf8_lossy(&body);
    let meta = parse_meta(&html);
    let mut p = LinkPreview {
        url: url.to_string(),
        title: meta.title,
        description: meta.description,
        site: if meta.site.is_empty() {
            site_fallback
        } else {
            meta.site
        },
        ..Default::default()
    };
    if let Some(img) = meta.image.and_then(|i| final_url.join(&i).ok())
        && let Some((_, bytes, kind)) = get_capped(&img, MAX_IMAGE, "image/*").await
        && (kind.starts_with("image/") || kind.is_empty())
        && let Some((b64, w, h)) = shrink(&bytes)
    {
        p.image = b64;
        p.image_width = w;
        p.image_height = h;
    }
    Some(p)
}

/// Decode, shrink to [IMAGE_EDGE] on the longest side and keep as a JPEG.
fn shrink(bytes: &[u8]) -> Option<(String, u32, u32)> {
    let img = image::load_from_memory(bytes).ok()?;
    let img = if img.width().max(img.height()) > IMAGE_EDGE {
        img.thumbnail(IMAGE_EDGE, IMAGE_EDGE)
    } else {
        img
    };
    let rgb = image::DynamicImage::ImageRgb8(img.to_rgb8());
    let mut out = std::io::Cursor::new(Vec::new());
    let enc = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, 78);
    rgb.write_with_encoder(enc).ok()?;
    let b64 = base64::engine::general_purpose::STANDARD.encode(out.into_inner());
    Some((b64, rgb.width(), rgb.height()))
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct PageMeta {
    pub title: String,
    pub description: String,
    pub site: String,
    pub image: Option<String>,
}

/// Open Graph and Twitter tags first, then `<title>` and the description meta.
pub(crate) fn parse_meta(html: &str) -> PageMeta {
    let head = match html.find("</head>") {
        Some(i) => &html[..i],
        None => html,
    };
    let tag = regex::Regex::new(r"(?is)<meta\b[^>]*>").expect("meta regex");
    let attr = regex::Regex::new(
        r#"(?is)\b(property|name|content)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+))"#,
    )
    .expect("attr regex");
    let mut found = std::collections::HashMap::<String, String>::new();
    for m in tag.find_iter(head) {
        let mut key = String::new();
        let mut content = None;
        for c in attr.captures_iter(m.as_str()) {
            let v = c
                .get(2)
                .or_else(|| c.get(3))
                .or_else(|| c.get(4))
                .map(|v| v.as_str())
                .unwrap_or_default();
            match c[1].to_ascii_lowercase().as_str() {
                "content" => content = Some(v.to_string()),
                _ => key = v.to_ascii_lowercase(),
            }
        }
        if let Some(c) = content
            && !key.is_empty()
            && !c.trim().is_empty()
        {
            found
                .entry(key)
                .or_insert_with(|| decode_entities(c.trim()));
        }
    }
    let pick = |keys: &[&str]| {
        keys.iter()
            .find_map(|k| found.get(*k).cloned())
            .unwrap_or_default()
    };
    let title_tag = regex::Regex::new(r"(?is)<title[^>]*>(.*?)</title>")
        .expect("title regex")
        .captures(head)
        .map(|c| decode_entities(c[1].trim()))
        .unwrap_or_default();
    let mut title = pick(&["og:title", "twitter:title"]);
    if title.is_empty() {
        title = title_tag;
    }
    let image = pick(&[
        "og:image",
        "og:image:url",
        "og:image:secure_url",
        "twitter:image",
        "twitter:image:src",
    ]);
    PageMeta {
        title: squash(&title, 200),
        description: squash(
            &pick(&["og:description", "twitter:description", "description"]),
            300,
        ),
        site: squash(&pick(&["og:site_name"]), 80),
        image: (!image.is_empty()).then_some(image),
    }
}

fn squash(s: &str, max: usize) -> String {
    let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if one.chars().count() <= max {
        return one;
    }
    let cut: String = one.chars().take(max).collect();
    format!("{}…", cut.trim_end())
}

fn decode_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&nbsp;", " ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_graph_wins_over_the_title_tag() {
        let html = r#"<html><head><title>Plain</title>
            <meta property="og:title" content="Rich &amp; tidy">
            <meta name="description" content="Fallback">
            <meta property='og:description' content='The summary'>
            <meta content="https://x.test/a.png" property="og:image">
            <meta property="og:site_name" content="Example">
            </head><body><meta property="og:title" content="late"></body></html>"#;
        let m = parse_meta(html);
        assert_eq!(m.title, "Rich & tidy");
        assert_eq!(m.description, "The summary");
        assert_eq!(m.site, "Example");
        assert_eq!(m.image.as_deref(), Some("https://x.test/a.png"));
    }

    #[test]
    fn title_tag_and_description_stand_in() {
        let m = parse_meta(
            "<head><title> A  page </title><meta name=description content=Short></head>",
        );
        assert_eq!(m.title, "A page");
        assert_eq!(m.description, "Short");
        assert!(m.image.is_none());
    }

    #[test]
    fn private_addresses_are_refused() {
        for ip in [
            "127.0.0.1",
            "10.0.0.5",
            "192.168.1.2",
            "172.16.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "::1",
            "fd00::1",
            "fe80::1",
            "::ffff:127.0.0.1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["93.184.216.34", "2606:4700::6810:84e5"] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn a_picture_shrinks_to_a_small_jpeg() {
        let img = image::DynamicImage::new_rgb8(1600, 900);
        let mut png = std::io::Cursor::new(Vec::new());
        img.write_to(&mut png, image::ImageFormat::Png).unwrap();
        let (b64, w, h) = shrink(&png.into_inner()).unwrap();
        assert_eq!((w, h), (480, 270));
        assert!(!b64.is_empty());
    }
}
