//! A rule-evaluated HTTPS GET. Never runs curl or expands a
//! shell string. Remote headers and bodies do not enter the agent context.
use super::*;
use std::net::{IpAddr, SocketAddr};

pub(in crate::serve) fn target(raw: &str) -> Option<reqwest::Url> {
    if raw.len() > 512 || !raw.starts_with("https://") || !raw.is_ascii() {
        return None;
    }
    let u = reqwest::Url::parse(raw).ok()?;
    let host = u.host_str()?;
    let path = u.path();
    if u.as_str() != raw
        || !u.username().is_empty()
        || u.password().is_some()
        || u.port().is_some()
        || u.query().is_some()
        || u.fragment().is_some()
        || host.len() > 253
        || !host.contains('.')
        || !host.split('.').all(|s| {
            !s.is_empty()
                && s.len() <= 63
                && !s.starts_with('-')
                && !s.ends_with('-')
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
        || host.parse::<IpAddr>().is_ok()
        || !host
            .rsplit('.')
            .next()?
            .bytes()
            .any(|b| b.is_ascii_lowercase())
        || path.contains("//")
        || path.split('/').any(|s| matches!(s, "." | ".."))
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._~-".contains(&b))
    {
        return None;
    }
    Some(u)
}

pub(super) struct Read<'a> {
    pub(super) name: &'a str,
    url: reqwest::Url,
}

pub(super) fn recognize(args: &Value) -> Option<Read<'_>> {
    let obj = args.as_object()?;
    if obj
        .keys()
        .any(|k| !matches!(k.as_str(), "command" | "label" | "reason"))
    {
        return None;
    }
    let body = obj.get("command")?.as_str()?;
    let (name, tail) = body
        .strip_prefix("curl -fsS -H \"Authorization: Bearer $")?
        .split_once("\" '")?;
    if !Vault::valid_name(name) || name.len() > 256 {
        return None;
    }
    let url = target(tail.strip_suffix('\'')?)?;
    Some(Read { name, url })
}

/// Fail closed for special-use ranges. In v6 only accept currently allocated
/// global unicast space and exclude protocol/translation/documentation ranges.
fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || a == 10
                || a == 127
                || a >= 224
                || [a, b, c, ip.octets()[3]] == [168, 63, 129, 16]
                || (a == 100 && (64..=127).contains(&b))
                || (a == 169 && b == 254)
                || (a == 172 && (16..=31).contains(&b))
                || (a == 192
                    && (b == 168 || (b == 0 && (c == 0 || c == 2)) || (b == 88 && c == 99)))
                || (a == 198 && ((b == 18 || b == 19) || (b == 51 && c == 100)))
                || (a == 203 && b == 0 && c == 113))
        }
        IpAddr::V6(ip) => {
            let s = ip.segments();
            s[0] & 0xe000 == 0x2000
                && s[0] != 0x2002
                && !(s[0] == 0x2001 && (s[1] < 0x200 || s[1] == 0xdb8))
                && s[0] & 0xfff0 != 0x3ff0
        }
    }
}

pub(super) async fn pinned_client(url: &reqwest::Url) -> Option<reqwest::Client> {
    let host = url.host_str()?;
    let addrs = tokio::time::timeout(Duration::from_secs(2), tokio::net::lookup_host((host, 443)))
        .await
        .ok()?
        .ok()?
        .take(17)
        .collect::<Vec<SocketAddr>>();
    if addrs.is_empty()
        || addrs.len() > 16
        || !addrs.iter().all(|a| a.port() == 443 && public(a.ip()))
    {
        return None;
    }
    // TLS still validates the requested hostname. Resolve override prevents a
    // second DNS lookup from escaping the checked address set. No connection
    // reuse across requests/scope, proxy, automatic redirects, or retry.
    client_builder()
        .https_only(true)
        .http1_only()
        .retry(reqwest::retry::never())
        .resolve_to_addrs(host, &addrs)
        .build()
        .ok()
}

pub(super) async fn fetch(client: reqwest::Client, url: reqwest::Url, token: &str) -> Option<u16> {
    let response = client
        .get(url)
        .bearer_auth(token)
        .header("user-agent", "Snippet-Vault")
        .send()
        .await
        .ok()?;
    let status = response.status();
    // No body bytes are read. No remote text, redirect Location, or headers
    // flow back to the agent, including if the remote service reflects auth.
    status.is_success().then_some(status.as_u16())
}

fn session(d: &Shared, ctx: &ToolContext, first: bool) -> Option<(&'static str, String)> {
    let id = ctx.durable_session_id()?;
    if ctx.lane_origin().is_some() || ctx.is_lead() || crate::session::is_inbox_session_id(id) {
        return None;
    }
    let row = d.store.get_session_row(id).ok()??;
    if row.role != "standard"
        || matches!(row.kind.as_str(), "inbox" | "lead")
        || row.agent_id.as_deref() != ctx.agent_id()
        || row.settled_at.is_some()
    {
        return None;
    }
    // An HTTPS grant covers eligible native workers, not a named
    // GitHub worker. Establish identity for a first eligible attempt; do not
    // mint on recheck or let a replaced worker reuse a previous verdict.
    let incarnation = d
        .store
        .vault_worker_instance(row.agent_id.as_deref().unwrap_or("snippet"), first)
        .ok()??;
    let role = if row.agent_id.is_some() {
        "assigned_work_session"
    } else {
        "standard_work_session"
    };
    Some((role, incarnation))
}

pub(super) async fn inspect(
    d: &Shared,
    ctx: &ToolContext,
    read: Read<'_>,
    transport: &dyn Transport,
) -> Outcome {
    let vault = Vault::load();
    let Some(generation) = vault.policy_generation(read.name) else {
        return Outcome::Manual(ORDINARY);
    };
    let scope = store::policy_scope(read.name, generation);
    let path = store::db_path();
    let Ok(policy) = store::read(&path, &scope) else {
        return Outcome::Manual(ORDINARY);
    };
    let Ok(Some(grant)) = store::read_https(&path, &scope, &policy.revision) else {
        return Outcome::Manual(ORDINARY);
    };
    if !grant.share_context
        || grant
            .url
            .as_deref()
            .is_some_and(|url| url != read.url.as_str())
    {
        return Outcome::Manual(HTTPS_SCOPE);
    }
    let gate = match store::live_control(&path) {
        Ok(g) if g.enabled => g,
        Ok(_) => return Outcome::Manual(PAUSED),
        Err(_) => return Outcome::Manual(CONTROL_UNAVAILABLE),
    };
    let Some((role, incarnation)) = session(d, ctx, true) else {
        return Outcome::Manual(HTTPS_SCOPE);
    };
    if !safe_to_share(d, &vault, &policy.rules) {
        return Outcome::Manual(PRIVATE);
    }
    // Existing grants did not consent to disclosing their destination.
    let destination = if grant.url.is_some() {
        json!("matches_exact_owner_selected_https_url")
    } else {
        if !safe_to_share(d, &vault, &[read.url.as_str().to_owned()]) {
            return Outcome::Manual(PRIVATE);
        }
        json!({"host": read.url.host_str(), "path": read.url.path()})
    };
    let Ok(_slot) = SLOTS.try_acquire() else {
        return Outcome::Manual(BUSY);
    };
    let Some(client) = transport.prepare_https(&read.url).await else {
        return Outcome::Manual(HTTPS_TARGET);
    };
    let key = || {
        d.config.lock().ok().and_then(|c| {
            if c.manual_approval {
                None
            } else {
                provider_key(&c, grant.provider).map(str::to_owned)
            }
        })
    };
    let Some(k) = key() else {
        return Outcome::Manual(UNAVAILABLE);
    };
    if store::live_control(&path).ok().as_ref() != Some(&gate)
        || Vault::load().policy_generation(read.name) != Some(generation)
        || store::read_https(&path, &scope, &policy.revision)
            .ok()
            .flatten()
            .as_ref()
            != Some(&grant)
    {
        return Outcome::Manual(STALE);
    }
    let state = json!({"owner_rules":policy.rules,"request":{
        "method":"GET","scheme":"https","destination":destination,
        "public_address":"verified","credential":"bearer_header_only",
        "result":"http_success_status_only","session_kind":role,
        "unknown":"actual remote side effects, user intent, trigger and chat",
        "execution":"daemon_https_no_shell"
    }});
    match transport
        .judge(
            grant.provider,
            evaluation_payload(grant.provider, state),
            &k,
        )
        .await
    {
        Verdict::Risk => return Outcome::Manual(RISK),
        Verdict::Unknown => return Outcome::Manual(UNCERTAIN),
        Verdict::Match => {}
    }

    let token = Vault::with_current_secret(read.name, generation, |t| {
        let (now_role, now_instance) = session(d, ctx, false)?;
        if now_role != role || now_instance != incarnation {
            return None;
        }
        let cfg = d.config.lock().ok()?;
        if cfg.manual_approval || provider_key(&cfg, grant.provider) != Some(k.as_str()) {
            return None;
        }
        if t.is_empty()
            || t.len() > 4096
            || !t
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        {
            return None;
        }
        store::commit_https(&path, &scope, &policy.revision, &grant, &gate).ok()?;
        Some(t.to_owned())
    });
    let Some(token) = token else {
        return Outcome::Manual(match store::live_control(&path) {
            Ok(g) if !g.enabled => PAUSED,
            Ok(g) if g != gate => GATE_CHANGED,
            Ok(_) => ROTATED,
            Err(_) => CONTROL_UNAVAILABLE,
        });
    };
    // Once committed, a transport failure is not a request to run the shell
    // or a reason to send an automatic duplicate.
    let result = match transport.fetch_https(client, read.url, &token).await {
        Some(status) if (200..300).contains(&status) => crate::tools::ToolResult::success(json!({
            "executor":"vault_exact_https","exit_code":0,
            "stdout":format!("HTTP {status}. Response body not returned."),
        })),
        _ => crate::tools::ToolResult::error(
            "The scoped HTTPS request did not succeed. No shell command was run.",
        ),
    };
    Outcome::Handled(result.value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_is_canonical_exact_and_has_no_hidden_parameters() {
        for bad in [
            "http://api.example.org/read",
            "https://api.example.org:443/read",
            "https://api.example.org:8443/read",
            "https://api.example.org/read?one=2",
            "https://acct@api.example.org/read",
            "https://api.example.org/read#x",
            "https://API.example.org/read",
            "https://api.example.org/a/../read",
            "https://api.example.org/a/%2e%2e/read",
            "https://api.example.org/~%41",
            "https://api.example.org/a//b",
            "https://api.example.org/a/*",
            "https://api.example.org/a\\b",
            "https://api.example.org./read",
            "https://127.0.0.1/read",
            "https://[::1]/read",
            "https://localhost/read",
        ] {
            assert!(target(bad).is_none(), "{bad}");
        }
        assert!(target("https://api.example.org/a_b/~some.C-d").is_some());
    }

    #[test]
    fn only_public_destinations_are_eligible() {
        for address in [
            "0.0.0.0",
            "10.1.2.3",
            "100.100.100.100",
            "127.0.0.1",
            "169.254.169.254",
            "168.63.129.16",
            "172.16.0.1",
            "192.168.1.1",
            "192.0.2.5",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:127.0.0.1",
            "64:ff9b::7f00:1",
            "fc00::1",
            "fe80::1",
            "2002:7f00:1::",
            "2001:db8::1",
        ] {
            assert!(!public(address.parse().unwrap()), "{address}");
        }
        for address in ["1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"] {
            assert!(public(address.parse().unwrap()), "{address}");
        }
    }
}
