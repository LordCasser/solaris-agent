//! Optional HTTP(S) proxy configuration, strict validation, unified `no_proxy` matcher,
//! per-request environment proxy resolution, and pooled `reqwest::Client` transport (Layer 2).
//!
//! Zero `unsafe` code, zero new crate dependencies. Never uses `reqwest::NoProxy::from_string`
//! or `hyper_util::client::proxy::matcher::Matcher::from_system`; both `Env` and `Custom`
//! clients build via `.redirect(Policy::none()).no_proxy().proxy(reqwest::Proxy::custom(...))`
//! backed by this module's exact cross-language matcher.
//!
//! TLS feature gating (`Cargo.toml`):
//! - Default (`default = ["default-tls"]`): enables `reqwest/default-tls` for out-of-the-box HTTPS.
//! - `--no-default-features`: zero TLS crates compiled; plain HTTP works without any rustls provider panic.
//! - `default-features = false, features = ["rustls-no-provider"]`: enables `reqwest/rustls-no-provider`
//!   so host applications installing their own `rustls::crypto::CryptoProvider` (e.g. `ring`) omit `aws-lc-sys`.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, OnceLock};

use reqwest::{Client, Url, redirect::Policy};
use serde_json::json;

use crate::errors::{Error, Result};

/// Explicit custom proxy settings (`url` OR `http`/`https`, mutually exclusive, plus `no_proxy`).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CustomProxyConfig {
    /// Proxy URL applied to both `http://` and `https://` target requests.
    /// Mutually exclusive with `http` / `https`.
    pub url: Option<String>,
    /// Proxy URL applied only to `http://` target requests. Mutually exclusive with `url`.
    pub http: Option<String>,
    /// Proxy URL applied only to `https://` target requests. Mutually exclusive with `url`.
    pub https: Option<String>,
    /// Bypass rules: `*`, case-insensitive exact host/IP (incl. `[::1]`), optional `:port`,
    /// domain suffixes (`example.com` / `.example.com`), and IPv4/IPv6 CIDR ranges.
    pub no_proxy: Vec<String>,
}

impl CustomProxyConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    pub fn with_http(mut self, http: impl Into<String>) -> Self {
        self.http = Some(http.into());
        self
    }

    pub fn with_https(mut self, https: impl Into<String>) -> Self {
        self.https = Some(https.into());
        self
    }

    pub fn with_no_proxy<I, S>(mut self, entries: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.no_proxy = entries.into_iter().map(Into::into).collect();
        self
    }
}

impl fmt::Debug for CustomProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CustomProxyConfig")
            .field("url", &self.url.as_deref().map(redact_proxy_url))
            .field("http", &self.http.as_deref().map(redact_proxy_url))
            .field("https", &self.https.as_deref().map(redact_proxy_url))
            .field("no_proxy", &self.no_proxy)
            .finish()
    }
}

/// Transport proxy mode for [`crate::DefaultProtocol`].
#[derive(Clone, Default, PartialEq, Eq)]
pub enum ProxyConfig {
    /// Direct connection, ignoring all proxy environment variables and OS system proxies (default).
    #[default]
    None,
    /// Per-request resolution of `http_proxy`/`HTTP_PROXY`, `https_proxy`/`HTTPS_PROXY`,
    /// `all_proxy`/`ALL_PROXY`, and `no_proxy`/`NO_PROXY` (no OS system proxy fallback).
    Env,
    /// Explicit proxy URL(s) and optional `no_proxy` bypass rules.
    Custom(CustomProxyConfig),
}

impl ProxyConfig {
    pub fn none() -> Self {
        Self::None
    }

    pub fn env() -> Self {
        Self::Env
    }

    pub fn url(url: impl Into<String>) -> Self {
        Self::Custom(CustomProxyConfig::new().with_url(url))
    }

    pub fn custom(config: CustomProxyConfig) -> Self {
        Self::Custom(config)
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("ProxyConfig::None"),
            Self::Env => f.write_str("ProxyConfig::Env"),
            Self::Custom(cfg) => f.debug_tuple("ProxyConfig::Custom").field(cfg).finish(),
        }
    }
}

/// Redact any userinfo component in a proxy URL string as `***` (never leaks username or password).
pub(crate) fn redact_proxy_url(raw: &str) -> String {
    if let Some((scheme, rest)) = raw.split_once("://") {
        let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let authority = &rest[..auth_end];
        let suffix = &rest[auth_end..];
        if let Some((_, host_port)) = authority.rsplit_once('@') {
            return format!("{scheme}://***@{host_port}{suffix}");
        }
        return raw.to_owned();
    }
    let auth_end = raw.find(['/', '?', '#']).unwrap_or(raw.len());
    let authority = &raw[..auth_end];
    let suffix = &raw[auth_end..];
    if let Some((_, host_port)) = authority.rsplit_once('@') {
        return format!("***@{host_port}{suffix}");
    }
    raw.to_owned()
}

fn invalid_proxy(field: &str) -> Error {
    Error::new("invalid-proxy", 400).with_details(json!({"field": field}))
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Verify `%XX` percent-encoding and UTF-8 validity inside raw userinfo.
fn validate_userinfo_percent_encoding(raw_userinfo: &str) -> bool {
    let bytes = raw_userinfo.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return false;
            }
            let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) else {
                return false;
            };
            decoded.push((hi << 4) | lo);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    std::str::from_utf8(&decoded).is_ok()
}

/// Strictly validate a proxy URL string (`http://` or `https://` only, non-empty host,
/// valid `%XX` userinfo, empty or `/` path, no `?query`/`#fragment`/whitespace/control chars).
pub(crate) fn validate_proxy_url(raw: &str, field: &str) -> Result<Url> {
    if raw.is_empty() {
        return Err(invalid_proxy(field));
    }
    if raw.bytes().any(|b| b <= 0x20 || b == 0x7f || b == b'\\') {
        return Err(invalid_proxy(field));
    }
    let after_scheme = if let Some(rest) = raw
        .get(..7)
        .filter(|s| s.eq_ignore_ascii_case("http://"))
        .map(|_| &raw[7..])
    {
        rest
    } else if let Some(rest) = raw
        .get(..8)
        .filter(|s| s.eq_ignore_ascii_case("https://"))
        .map(|_| &raw[8..])
    {
        rest
    } else {
        return Err(invalid_proxy(field));
    };
    // Reject `http:///host` or empty authority.
    if after_scheme.is_empty() || after_scheme.starts_with('/') {
        return Err(invalid_proxy(field));
    }
    let auth_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let raw_authority = &after_scheme[..auth_end];
    let raw_tail = &after_scheme[auth_end..];
    // Validate raw tail BEFORE `Url::parse` so dot-segment paths (`/foo/..`, `/.`, `/..`)
    // and `?query`/`#fragment` are strictly rejected rather than normalized to `"/"`.
    if !matches!(raw_tail, "" | "/") {
        return Err(invalid_proxy(field));
    }
    let raw_hostport = if let Some((raw_userinfo, hostport)) = raw_authority.rsplit_once('@') {
        if !validate_userinfo_percent_encoding(raw_userinfo) {
            return Err(invalid_proxy(field));
        }
        hostport
    } else {
        raw_authority
    };
    if raw_hostport.is_empty() {
        return Err(invalid_proxy(field));
    }
    // Validate any explicit `:port` BEFORE `Url::parse` so empty trailing `:` (e.g.
    // `http://127.0.0.1:` or `http://[::1]:`) is strictly rejected rather than stripped.
    if raw_hostport.starts_with('[') {
        let Some(close) = raw_hostport.find(']') else {
            return Err(invalid_proxy(field));
        };
        let rest = &raw_hostport[close + 1..];
        if !rest.is_empty() {
            let Some(port_str) = rest.strip_prefix(':') else {
                return Err(invalid_proxy(field));
            };
            if parse_port_strict(port_str).is_none() {
                return Err(invalid_proxy(field));
            }
        }
    } else if let Some((_, port_str)) = raw_hostport.split_once(':')
        && parse_port_strict(port_str).is_none()
    {
        return Err(invalid_proxy(field));
    }

    let parsed = Url::parse(raw).map_err(|_| invalid_proxy(field))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(invalid_proxy(field));
    }
    if parsed.host().is_none() || parsed.host_str().unwrap_or("").is_empty() {
        return Err(invalid_proxy(field));
    }
    if parsed.port() == Some(0) {
        return Err(invalid_proxy(field));
    }
    if !matches!(parsed.path(), "" | "/") {
        return Err(invalid_proxy(field));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(invalid_proxy(field));
    }
    Ok(parsed)
}

// ==================== Unified `no_proxy` Rule Parser & Matcher ====================

#[derive(Clone, Debug, PartialEq, Eq)]
enum NoProxyRule {
    Any,
    Cidr { addr: IpAddr, prefix_len: u8 },
    Ip { addr: IpAddr, port: Option<u16> },
    Domain { suffix: String, port: Option<u16> },
}

fn parse_port_strict(s: &str) -> Option<u16> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<u16>().ok().filter(|p| *p >= 1)
}

fn valid_domain_suffix(s: &str) -> bool {
    if s.is_empty() || s.starts_with('.') || s.ends_with('.') || s.contains("..") {
        return false;
    }
    s.split('.').all(|label| {
        !label.is_empty()
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    })
}

fn parse_no_proxy_entry(entry: &str) -> Option<NoProxyRule> {
    if entry.is_empty()
        || !entry.is_ascii()
        || entry
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || b == b',')
    {
        return None;
    }
    if entry == "*" {
        return Some(NoProxyRule::Any);
    }
    if entry.contains('*') {
        return None;
    }
    // CIDR: `<ip>/<prefix>` (also tolerates bracketed IPv6 `[::1]/128`).
    if let Some((ip_part, prefix_part)) = entry.split_once('/') {
        if prefix_part.contains('/') || prefix_part.is_empty() || !prefix_part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let ip_clean = if ip_part.starts_with('[') || ip_part.ends_with(']') {
            ip_part.strip_prefix('[')?.strip_suffix(']')?
        } else {
            ip_part
        };
        let addr: IpAddr = ip_clean.parse().ok()?;
        let prefix_len: u8 = prefix_part.parse().ok()?;
        let max_prefix = match addr {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        if prefix_len > max_prefix {
            return None;
        }
        return Some(NoProxyRule::Cidr { addr, prefix_len });
    }
    // Bracketed IPv6: `[::1]` or `[::1]:8080`.
    if entry.starts_with('[') {
        let close = entry.find(']')?;
        let ip_str = &entry[1..close];
        let v6: Ipv6Addr = ip_str.parse().ok()?;
        let rest = &entry[close + 1..];
        let port = if rest.is_empty() {
            None
        } else {
            let port_str = rest.strip_prefix(':')?;
            Some(parse_port_strict(port_str)?)
        };
        return Some(NoProxyRule::Ip {
            addr: IpAddr::V6(v6),
            port,
        });
    }
    if entry.contains('[') || entry.contains(']') {
        return None;
    }
    // Unbracketed IPv6 (contains >= 2 colons): NEVER misparse as `host:port`!
    if entry.bytes().filter(|&b| b == b':').count() > 1 {
        let v6: Ipv6Addr = entry.parse().ok()?;
        return Some(NoProxyRule::Ip {
            addr: IpAddr::V6(v6),
            port: None,
        });
    }
    // Single optional `:port` on hostname or IPv4.
    let (host_part, port) = if let Some((h, p_str)) = entry.split_once(':') {
        (h, Some(parse_port_strict(p_str)?))
    } else {
        (entry, None)
    };
    if host_part.is_empty() {
        return None;
    }
    if let Ok(v4) = host_part.parse::<Ipv4Addr>() {
        return Some(NoProxyRule::Ip {
            addr: IpAddr::V4(v4),
            port,
        });
    }
    let suffix_raw = host_part.strip_prefix('.').unwrap_or(host_part);
    // Reject leading-dot IPv4 literals such as `.127.0.0.1`.
    if host_part.starts_with('.') && suffix_raw.parse::<Ipv4Addr>().is_ok() {
        return None;
    }
    if !valid_domain_suffix(suffix_raw) {
        return None;
    }
    Some(NoProxyRule::Domain {
        suffix: suffix_raw.to_ascii_lowercase(),
        port,
    })
}

impl NoProxyRule {
    fn matches(&self, target_url: &Url) -> bool {
        let Some(raw_host) = target_url.host_str() else {
            return false;
        };
        let host_unbracketed = raw_host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(raw_host);
        let target_ip: Option<IpAddr> = host_unbracketed.parse().ok();
        let target_port = target_url.port_or_known_default();

        match self {
            Self::Any => true,
            Self::Cidr { addr, prefix_len } => match (addr, target_ip) {
                (IpAddr::V4(net), Some(IpAddr::V4(ip))) => {
                    let mask = if *prefix_len == 0 {
                        0u32
                    } else {
                        !0u32 << (32 - *prefix_len)
                    };
                    (u32::from(*net) & mask) == (u32::from(ip) & mask)
                }
                (IpAddr::V6(net), Some(IpAddr::V6(ip))) => {
                    let mask = if *prefix_len == 0 {
                        0u128
                    } else {
                        !0u128 << (128 - *prefix_len)
                    };
                    (u128::from(*net) & mask) == (u128::from(ip) & mask)
                }
                _ => false,
            },
            Self::Ip { addr, port } => {
                target_ip == Some(*addr) && port.is_none_or(|p| target_port == Some(p))
            }
            Self::Domain { suffix, port } => {
                // Domain suffix rules NEVER match IPv4/IPv6 literals (e.g. `"1"` or `".0.1"` vs `127.0.0.1`).
                if target_ip.is_some() {
                    return false;
                }
                if let Some(p) = port
                    && target_port != Some(*p)
                {
                    return false;
                }
                let host_lower = host_unbracketed.trim_end_matches('.').to_ascii_lowercase();
                host_lower == *suffix
                    || (host_lower.len() > suffix.len()
                        && host_lower.ends_with(suffix.as_str())
                        && host_lower.as_bytes()[host_lower.len() - suffix.len() - 1] == b'.')
            }
        }
    }
}

#[derive(Clone)]
struct CompiledCustomProxy {
    http: Option<Url>,
    https: Option<Url>,
    no_proxy: Vec<NoProxyRule>,
}

impl CompiledCustomProxy {
    fn compile(cfg: &CustomProxyConfig) -> Result<Self> {
        let has_url = cfg.url.is_some();
        let has_split = cfg.http.is_some() || cfg.https.is_some();
        if (has_url && has_split) || (!has_url && !has_split) {
            return Err(invalid_proxy("proxy"));
        }
        let (http, https) = if let Some(ref u) = cfg.url {
            let parsed = validate_proxy_url(u, "url")?;
            (Some(parsed.clone()), Some(parsed))
        } else {
            let http_u = match cfg.http {
                Some(ref h) => Some(validate_proxy_url(h, "http")?),
                None => None,
            };
            let https_u = match cfg.https {
                Some(ref hs) => Some(validate_proxy_url(hs, "https")?),
                None => None,
            };
            (http_u, https_u)
        };
        let mut no_proxy = Vec::with_capacity(cfg.no_proxy.len());
        for raw_entry in &cfg.no_proxy {
            let rule = parse_no_proxy_entry(raw_entry)
                .ok_or_else(|| invalid_proxy("noProxy"))?;
            no_proxy.push(rule);
        }
        Ok(Self {
            http,
            https,
            no_proxy,
        })
    }

    fn resolve(&self, target_url: &Url) -> Option<Url> {
        if self.no_proxy.iter().any(|r| r.matches(target_url)) {
            return None;
        }
        match target_url.scheme() {
            "http" => self.http.clone(),
            "https" => self.https.clone(),
            _ => None,
        }
    }
}

// ==================== Per-Request Environment Proxy Resolution ====================

fn lookup_nonempty_env<F>(names: &[&str], get_env: &F) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    for &name in names {
        if let Some(val) = get_env(name) {
            let trimmed = val.trim_matches(|c: char| c.is_ascii_whitespace());
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// Resolve environment proxy variables for `target_url` (lowercase > uppercase,
/// empty/whitespace = unset, scheme-less `host:port` -> `http://`, fail-closed `Err(())`
/// when selected env proxy is malformed or uses an unsupported scheme such as `socks5://`).
pub(crate) fn resolve_env_proxy_with_lookup<F>(
    target_url: &Url,
    get_env: F,
) -> std::result::Result<Option<Url>, ()>
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(raw_no_proxy) = lookup_nonempty_env(&["no_proxy", "NO_PROXY"], &get_env) {
        for seg in raw_no_proxy.split(',') {
            let trimmed = seg.trim_matches(|c: char| c.is_ascii_whitespace());
            if trimmed.is_empty() {
                continue;
            }
            if let Some(rule) = parse_no_proxy_entry(trimmed)
                && rule.matches(target_url)
            {
                return Ok(None);
            }
        }
    }
    let selected = match target_url.scheme() {
        "http" => lookup_nonempty_env(
            &["http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"],
            &get_env,
        ),
        "https" => lookup_nonempty_env(
            &["https_proxy", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"],
            &get_env,
        ),
        _ => None,
    };
    let Some(raw_proxy) = selected else {
        return Ok(None);
    };
    let normalized = if raw_proxy.contains("://") {
        raw_proxy
    } else {
        format!("http://{raw_proxy}")
    };
    validate_proxy_url(&normalized, "env")
        .map(Some)
        .map_err(|_| ())
}

pub(crate) fn resolve_env_proxy_for_url(target_url: &Url) -> std::result::Result<Option<Url>, ()> {
    resolve_env_proxy_with_lookup(target_url, |name| std::env::var(name).ok())
}

// ==================== Pooled Transport Client ====================

static DIRECT_CLIENT: OnceLock<std::result::Result<Client, ()>> = OnceLock::new();

fn build_direct_client() -> std::result::Result<Client, ()> {
    Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .build()
        .map_err(|_| ())
}

/// Reusable HTTP transport client backing [`crate::DefaultProtocol`] and omitted-protocol dispatch.
#[derive(Clone)]
pub(crate) enum TransportClient {
    /// Shared infallible lazy direct `reqwest::Client` (ignores all env/OS proxies).
    DirectLazy,
    /// Eagerly constructed pooled `reqwest::Client` with explicit `reqwest::Proxy::custom` routing.
    Pooled {
        client: Client,
        validate_env: bool,
    },
}

impl TransportClient {
    pub(crate) fn from_proxy_config(proxy: &ProxyConfig) -> Result<Self> {
        match proxy {
            ProxyConfig::None => Ok(Self::DirectLazy),
            ProxyConfig::Env => {
                let client = Client::builder()
                    .redirect(Policy::none())
                    .no_proxy()
                    .proxy(reqwest::Proxy::custom(|url| {
                        resolve_env_proxy_for_url(url).ok().flatten()
                    }))
                    .build()
                    .map_err(|_| Error::model("transport", true))?;
                Ok(Self::Pooled {
                    client,
                    validate_env: true,
                })
            }
            ProxyConfig::Custom(cfg) => {
                let compiled = Arc::new(CompiledCustomProxy::compile(cfg)?);
                let client = Client::builder()
                    .redirect(Policy::none())
                    .no_proxy()
                    .proxy(reqwest::Proxy::custom(move |url| compiled.resolve(url)))
                    .build()
                    .map_err(|_| Error::model("transport", true))?;
                Ok(Self::Pooled {
                    client,
                    validate_env: false,
                })
            }
        }
    }

    pub(crate) fn is_env_mode(&self) -> bool {
        matches!(self, Self::Pooled { validate_env: true, .. })
    }

    pub(crate) fn client(&self) -> std::result::Result<&Client, ()> {
        match self {
            Self::DirectLazy => DIRECT_CLIENT.get_or_init(build_direct_client).as_ref().map_err(|_| ()),
            Self::Pooled { client, .. } => Ok(client),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use reqwest::Url;

    use super::{
        CompiledCustomProxy, CustomProxyConfig, ProxyConfig, parse_no_proxy_entry,
        redact_proxy_url, resolve_env_proxy_with_lookup, validate_proxy_url,
    };

    #[test]
    fn debug_and_redaction_never_leak_proxy_credentials() {
        let secret_user = "alice_secret_user";
        let secret_pass = "p4ssw0rd_leaked_never";
        let cfg = CustomProxyConfig::new()
            .with_http(format!("http://{secret_user}:{secret_pass}@proxy.corp:8080"))
            .with_https(format!("https://{secret_user}@proxy.corp:8443/"))
            .with_no_proxy(["localhost", "127.0.0.0/8"]);
        let dbg = format!("{:?}", ProxyConfig::Custom(cfg));
        assert!(!dbg.contains(secret_user), "{dbg}");
        assert!(!dbg.contains(secret_pass), "{dbg}");
        assert!(dbg.contains("http://***@proxy.corp:8080"), "{dbg}");
        assert!(dbg.contains("https://***@proxy.corp:8443/"), "{dbg}");
        assert_eq!(
            redact_proxy_url("http://u:p@weird@proxy:8080"),
            "http://***@proxy:8080"
        );
    }

    #[test]
    fn proxy_url_validation_enforces_strict_contract() {
        for ok in [
            "http://127.0.0.1:8080",
            "https://proxy.corp:8443/",
            "http://alice@proxy.corp:8080",
            "http://alice:secret@proxy.corp:8080",
            "http://%E7%94%A8%E6%88%B7:%E5%AF%86%E7%A0%81@127.0.0.1:8080",
            "http://[::1]:8080",
        ] {
            assert!(validate_proxy_url(ok, "url").is_ok(), "expected ok: {ok}");
        }
        for bad in [
            "",
            " http://127.0.0.1:8080",
            "http://127.0.0.1:8080 ",
            "socks5://127.0.0.1:1080",
            "ftp://127.0.0.1:21",
            "http://",
            "http:///foo",
            "http:127.0.0.1:8080",
            "http://127.0.0.1:8080/path",
            "http://127.0.0.1:8080/foo/..",
            "http://127.0.0.1:8080/.",
            "http://127.0.0.1:8080/..",
            "http://127.0.0.1:",
            "http://[::1]:",
            "http://127.0.0.1:0",
            "http://[::1]:0",
            "http://127.0.0.1:8080?q=1",
            "http://127.0.0.1:8080?",
            "http://127.0.0.1:8080#frag",
            "http://127.0.0.1:8080#",
            "http://user:bad%ZZ@127.0.0.1:8080",
            "http://user:bad%2@127.0.0.1:8080",
            "http://user:bad%FF@127.0.0.1:8080",
            "http://127.0.0.1:8080\n",
            "127.0.0.1:8080",
        ] {
            let err = validate_proxy_url(bad, "url").unwrap_err();
            assert_eq!(err.code, "invalid-proxy", "bad={bad}");
            assert_eq!(err.status, 400, "bad={bad}");
        }
    }

    #[test]
    fn custom_proxy_config_rejects_mutual_exclusion_and_bad_no_proxy() {
        // Neither url nor http/https
        assert_eq!(
            CompiledCustomProxy::compile(&CustomProxyConfig::new())
                .err()
                .unwrap()
                .code,
            "invalid-proxy"
        );
        // Mutually exclusive url + http
        assert_eq!(
            CompiledCustomProxy::compile(
                &CustomProxyConfig::new()
                    .with_url("http://127.0.0.1:8080")
                    .with_http("http://127.0.0.1:8081")
            )
            .err()
            .unwrap()
            .code,
            "invalid-proxy"
        );
        // Invalid no_proxy entries
        for bad_np in [
            "",
            " ",
            "a,b",
            "a b",
            ".",
            "..",
            ".127.0.0.1",
            "..example.com",
            "*.example.com",
            "example.com:0",
            "example.com:99999",
            "example.com:abc",
            "10.0.0.0/33",
            "10.0.0.0/99",
            "::1/129",
            "::1/200",
            "[::1]:0",
            ":8080",
            "foo\tbar",
            "foo\nbar",
        ] {
            let err = CompiledCustomProxy::compile(
                &CustomProxyConfig::new()
                    .with_url("http://127.0.0.1:8080")
                    .with_no_proxy([bad_np]),
            )
            .err()
            .unwrap_or_else(|| panic!("expected invalid-proxy for {bad_np:?}"));
            assert_eq!(err.code, "invalid-proxy");
            assert_eq!(err.status, 400);
        }
    }

    #[test]
    fn unified_no_proxy_matcher_handles_wildcard_ports_domains_cidr_and_ipv6() {
        let u = |s: &str| Url::parse(s).unwrap();

        // Exact `*` matches domains AND IPv4/IPv6 literals
        let any = parse_no_proxy_entry("*").unwrap();
        assert!(any.matches(&u("https://api.openai.com/v1")));
        assert!(any.matches(&u("http://127.0.0.1:8080/v1")));
        assert!(any.matches(&u("http://[::1]:8080/v1")));

        // Domain suffix: matches exact and subdomain, NEVER `notexample.com`, and NEVER IP literals!
        let dom = parse_no_proxy_entry(".Example.COM").unwrap();
        assert!(dom.matches(&u("https://example.com/v1")));
        assert!(dom.matches(&u("https://api.example.com/v1")));
        assert!(!dom.matches(&u("https://notexample.com/v1")));
        let dom_one = parse_no_proxy_entry("1").unwrap();
        assert!(!dom_one.matches(&u("http://127.0.0.1:8080/v1")));
        let dom_dot_0_1 = parse_no_proxy_entry(".0.1").unwrap();
        assert!(!dom_dot_0_1.matches(&u("http://127.0.0.1:8080/v1")));
        assert!(parse_no_proxy_entry(".127.0.0.1").is_none());

        // Optional `:port` with default 80/443 handling
        let dom_port = parse_no_proxy_entry("example.com:443").unwrap();
        assert!(dom_port.matches(&u("https://api.example.com/v1")));
        assert!(!dom_port.matches(&u("http://api.example.com/v1")));
        assert!(!dom_port.matches(&u("https://api.example.com:8443/v1")));

        // Unbracketed IPv6 `::1` NEVER misparsed as host:port; bracketed `[::1]:8080` checks port
        let v6_bare = parse_no_proxy_entry("::1").unwrap();
        assert!(v6_bare.matches(&u("http://[::1]:8080/v1")));
        assert!(v6_bare.matches(&u("http://[::1]:9090/v1")));
        let v6_port = parse_no_proxy_entry("[::1]:8080").unwrap();
        assert!(v6_port.matches(&u("http://[::1]:8080/v1")));
        assert!(!v6_port.matches(&u("http://[::1]:9090/v1")));

        // IPv4 & IPv6 CIDR
        let v4_cidr = parse_no_proxy_entry("10.0.0.0/8").unwrap();
        assert!(v4_cidr.matches(&u("http://10.1.2.3:8080/v1")));
        assert!(!v4_cidr.matches(&u("http://11.0.0.1/v1")));
        let v6_cidr = parse_no_proxy_entry("fe80::/10").unwrap();
        assert!(v6_cidr.matches(&u("http://[fe80::1]:8080/v1")));
        assert!(!v6_cidr.matches(&u("http://[2001:db8::1]/v1")));
    }

    #[test]
    fn env_proxy_resolution_precedence_normalization_and_fail_closed() {
        let u = |s: &str| Url::parse(s).unwrap();
        let make_lookup = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            move |name: &str| map.get(name).cloned()
        };

        // Lowercase takes precedence over uppercase; whitespace treated as unset
        let lookup = make_lookup(&[
            ("http_proxy", "   "),
            ("HTTP_PROXY", "proxy-upper.local:3128"),
            ("https_proxy", "http://lower.local:8080"),
            ("HTTPS_PROXY", "http://upper.local:8080"),
        ]);
        assert_eq!(
            resolve_env_proxy_with_lookup(&u("http://api.example.com/v1"), &lookup)
                .unwrap()
                .unwrap()
                .as_str(),
            "http://proxy-upper.local:3128/"
        );
        assert_eq!(
            resolve_env_proxy_with_lookup(&u("https://api.example.com/v1"), &lookup)
                .unwrap()
                .unwrap()
                .as_str(),
            "http://lower.local:8080/"
        );

        // Valid scheme-specific HTTPS_PROXY takes precedence over invalid ALL_PROXY=socks5://
        let lookup_mixed = make_lookup(&[
            ("HTTPS_PROXY", "http://good.local:8080"),
            ("ALL_PROXY", "socks5://127.0.0.1:1080"),
        ]);
        assert_eq!(
            resolve_env_proxy_with_lookup(&u("https://api.example.com/v1"), &lookup_mixed)
                .unwrap()
                .unwrap()
                .as_str(),
            "http://good.local:8080/"
        );
        // While http:// falls back to ALL_PROXY=socks5:// and FAILS CLOSED (Err)!
        assert!(resolve_env_proxy_with_lookup(&u("http://api.example.com/v1"), &lookup_mixed).is_err());

        // Malformed env proxy URLs (empty trailing port / dot-segment path) ALSO fail closed!
        for bad_env in [
            "http://127.0.0.1:",
            "http://[::1]:",
            "http://127.0.0.1:8080/foo/..",
            "http://127.0.0.1:8080/.",
            "http://127.0.0.1:8080/..",
        ] {
            let lookup_bad = make_lookup(&[("HTTP_PROXY", bad_env)]);
            assert!(
                resolve_env_proxy_with_lookup(&u("http://api.example.com/v1"), &lookup_bad)
                    .is_err(),
                "expected fail-closed Err for env proxy {bad_env}"
            );
        }

        // `no_proxy` bypasses even an invalid proxy env var
        let lookup_bypass = make_lookup(&[
            ("no_proxy", " , bad/cidr/x , 127.0.0.0/8 "),
            ("ALL_PROXY", "socks5://127.0.0.1:1080"),
        ]);
        assert_eq!(
            resolve_env_proxy_with_lookup(&u("http://127.0.0.1:9999/v1"), &lookup_bypass).unwrap(),
            None
        );
    }
}
