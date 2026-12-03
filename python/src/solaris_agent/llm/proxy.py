"""Optional HTTP/HTTPS proxy configuration, strict validation, unified ``no_proxy`` matching, and env resolution.

Zero third-party dependencies (pure standard library). Default mode is ``none`` (direct),
ignoring process proxy environment variables and OS system proxies. ``aiohttp.ClientSession``
is always constructed with ``trust_env=False``; proxy routing and UTF-8 Basic auth are
resolved explicitly per request via ``resolve_proxy_for_url``.
"""

from __future__ import annotations

import base64
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import ipaddress
import os
import re
from typing import Any, Literal
from urllib.parse import unquote, urlsplit

from ..errors import ServiceError

ProxyMode = Literal["none", "env", "custom"]

_PORT_RE = re.compile(r"^[0-9]{1,5}$", re.ASCII)
_HEX_RE = re.compile(r"^[0-9A-Fa-f]{2}$", re.ASCII)
_PREFIXLEN_RE = re.compile(r"^[0-9]{1,3}$", re.ASCII)
_HOST_CHARS_RE = re.compile(r"^[A-Za-z0-9._-]+$", re.ASCII)


class _EnvProxyConfigError(Exception):
    """Internal fail-closed error raised when a selected env proxy URL is malformed or unsupported."""


def _invalid_proxy(field: str | None = None, reason: str | None = None) -> ServiceError:
    details: dict[str, Any] = {}
    if field is not None:
        details["field"] = field
    if reason is not None:
        details["reason"] = reason
    return ServiceError("invalid-proxy", 400, details or None)


def _has_control_or_ws(value: str) -> bool:
    return any(ord(ch) <= 0x20 or ord(ch) == 0x7F for ch in value)


def _validate_percent_encoding(raw: str) -> bool:
    idx = 0
    n = len(raw)
    while idx < n:
        if raw[idx] == "%":
            if idx + 2 >= n or _HEX_RE.fullmatch(raw[idx + 1 : idx + 3]) is None:
                return False
            idx += 3
        else:
            idx += 1
    return True


def _parse_port(port_str: str) -> int | None:
    if _PORT_RE.fullmatch(port_str) is None:
        return None
    port = int(port_str)
    if 1 <= port <= 65535:
        return port
    return None


@dataclass(frozen=True)
class _ParsedProxyUrl:
    scheme: str
    clean_url: str
    redacted_url: str
    auth: tuple[str, str] | None


def _parse_proxy_url(raw: Any, *, allow_schemeless: bool = False) -> _ParsedProxyUrl | None:
    """Strictly parse an ``http://`` or ``https://`` proxy URL; returns ``None`` if invalid."""
    if not isinstance(raw, str):
        return None
    if allow_schemeless:
        s = raw.strip(" \t")
        if not s:
            return None
        if "://" not in s:
            s = "http://" + s
    else:
        s = raw
        if not s:
            return None

    if _has_control_or_ws(s):
        return None
    if "?" in s or "#" in s:
        return None
    if "://" not in s:
        return None

    raw_scheme, after_scheme = s.split("://", 1)
    scheme = raw_scheme.lower()
    if scheme not in ("http", "https"):
        return None
    if not after_scheme:
        return None

    parts = urlsplit(s)
    if parts.scheme != scheme:
        return None
    if parts.query or parts.fragment:
        return None
    if parts.path not in ("", "/"):
        return None

    netloc = parts.netloc
    if not netloc:
        return None

    auth: tuple[str, str] | None = None
    if "@" in netloc:
        raw_userinfo, hostport = netloc.rsplit("@", 1)
        if not raw_userinfo or "@" in raw_userinfo:
            return None
        if not _validate_percent_encoding(raw_userinfo):
            return None
        if ":" in raw_userinfo:
            raw_user, raw_pass = raw_userinfo.split(":", 1)
            try:
                user = unquote(raw_user, encoding="utf-8", errors="strict")
                password = unquote(raw_pass, encoding="utf-8", errors="strict")
            except UnicodeDecodeError:
                return None
        else:
            try:
                user = unquote(raw_userinfo, encoding="utf-8", errors="strict")
            except UnicodeDecodeError:
                return None
            password = ""
        auth = (user, password)
    else:
        hostport = netloc

    if not hostport:
        return None

    if hostport.startswith("["):
        close_idx = hostport.find("]")
        if close_idx <= 1:
            return None
        ipv6_raw = hostport[1:close_idx]
        rest = hostport[close_idx + 1 :]
        try:
            ipv6_addr = ipaddress.IPv6Address(ipv6_raw)
        except ValueError:
            return None
        port: int | None = None
        if rest:
            if not rest.startswith(":"):
                return None
            port = _parse_port(rest[1:])
            if port is None:
                return None
        clean_authority = f"[{ipv6_addr.compressed}]" + (f":{port}" if port is not None else "")
    else:
        if "[" in hostport or "]" in hostport:
            return None
        colon_count = hostport.count(":")
        if colon_count > 1:
            return None
        if colon_count == 1:
            host_raw, port_str = hostport.split(":", 1)
            port = _parse_port(port_str)
            if port is None:
                return None
        else:
            host_raw = hostport
            port = None
        if not host_raw or not host_raw.isascii():
            return None
        if _HOST_CHARS_RE.fullmatch(host_raw) is None:
            return None
        if host_raw in (".", "..") or host_raw.startswith(".") or ".." in host_raw:
            return None
        clean_authority = host_raw.lower() + (f":{port}" if port is not None else "")

    clean_url = f"{scheme}://{clean_authority}"
    redacted_url = f"{scheme}://***@{clean_authority}" if auth is not None else clean_url
    return _ParsedProxyUrl(
        scheme=scheme,
        clean_url=clean_url,
        redacted_url=redacted_url,
        auth=auth,
    )


@dataclass(frozen=True)
class _NoProxyRule:
    kind: Literal["wildcard", "cidr", "ip", "domain"]
    domain: str | None = None
    ip: ipaddress.IPv4Address | ipaddress.IPv6Address | None = None
    network: ipaddress.IPv4Network | ipaddress.IPv6Network | None = None
    port: int | None = None


def _parse_no_proxy_entry(raw: Any) -> _NoProxyRule | None:
    """Strictly parse one ``no_proxy`` entry; returns ``None`` if invalid."""
    if not isinstance(raw, str) or not raw:
        return None
    if not raw.isascii() or _has_control_or_ws(raw) or "," in raw:
        return None

    if raw == "*":
        return _NoProxyRule(kind="wildcard")
    if "*" in raw:
        return None
    if raw == ".":
        return None

    if "/" in raw:
        if raw.count("/") != 1:
            return None
        addr_part, prefix_part = raw.split("/", 1)
        if not addr_part or _PREFIXLEN_RE.fullmatch(prefix_part) is None:
            return None
        if "[" in addr_part or "]" in addr_part:
            return None
        try:
            net = ipaddress.ip_network(f"{addr_part}/{int(prefix_part)}", strict=False)
        except ValueError:
            return None
        return _NoProxyRule(kind="cidr", network=net)

    if raw.startswith("["):
        close_idx = raw.find("]")
        if close_idx <= 1:
            return None
        ipv6_raw = raw[1:close_idx]
        rest = raw[close_idx + 1 :]
        try:
            ipv6_addr = ipaddress.IPv6Address(ipv6_raw)
        except ValueError:
            return None
        port: int | None = None
        if rest:
            if not rest.startswith(":"):
                return None
            port = _parse_port(rest[1:])
            if port is None:
                return None
        return _NoProxyRule(kind="ip", ip=ipv6_addr, port=port)

    if "[" in raw or "]" in raw:
        return None

    colon_count = raw.count(":")
    if colon_count >= 2:
        try:
            ipv6_addr = ipaddress.IPv6Address(raw)
        except ValueError:
            return None
        return _NoProxyRule(kind="ip", ip=ipv6_addr, port=None)

    if colon_count == 1:
        host_raw, port_str = raw.split(":", 1)
        port = _parse_port(port_str)
        if port is None:
            return None
    else:
        host_raw = raw
        port = None

    if not host_raw or host_raw == ".":
        return None

    try:
        ipv4_addr = ipaddress.IPv4Address(host_raw)
        return _NoProxyRule(kind="ip", ip=ipv4_addr, port=port)
    except ValueError:
        pass

    domain = host_raw[1:] if host_raw.startswith(".") else host_raw
    if not domain or domain.startswith(".") or domain.endswith(".") or ".." in domain:
        return None
    if host_raw.startswith("."):
        try:
            ipaddress.IPv4Address(domain)
            return None
        except ValueError:
            pass
    if _HOST_CHARS_RE.fullmatch(domain) is None:
        return None
    return _NoProxyRule(kind="domain", domain=domain.lower(), port=port)


def _matches_no_proxy(target_url: str, rules: tuple[_NoProxyRule, ...]) -> bool:
    if not rules:
        return False
    parts = urlsplit(target_url)
    scheme = parts.scheme.lower()
    raw_host = parts.hostname
    if not raw_host:
        return False
    target_host = raw_host.rstrip(".").lower()
    target_port = parts.port
    if target_port is None:
        if scheme == "http":
            target_port = 80
        elif scheme == "https":
            target_port = 443

    target_ip: ipaddress.IPv4Address | ipaddress.IPv6Address | None = None
    try:
        target_ip = ipaddress.ip_address(target_host)
    except ValueError:
        target_ip = None

    for rule in rules:
        if rule.kind == "wildcard":
            return True
        if rule.kind == "cidr":
            if (
                target_ip is not None
                and rule.network is not None
                and target_ip.version == rule.network.version
                and target_ip in rule.network
            ):
                return True
        elif rule.kind == "ip":
            if target_ip is not None and target_ip == rule.ip:
                if rule.port is None or rule.port == target_port:
                    return True
        elif rule.kind == "domain":
            if target_ip is not None:
                continue
            if rule.port is not None and rule.port != target_port:
                continue
            if rule.domain is not None and (
                target_host == rule.domain or target_host.endswith("." + rule.domain)
            ):
                return True
    return False


def _validate_no_proxy_sequence(no_proxy: Any) -> tuple[tuple[str, ...], tuple[_NoProxyRule, ...]]:
    if isinstance(no_proxy, (str, bytes, bytearray, dict)):
        raise _invalid_proxy("noProxy", "must-be-sequence-of-strings")
    try:
        items = list(no_proxy)
    except TypeError:
        raise _invalid_proxy("noProxy", "must-be-sequence-of-strings") from None
    clean_raw: list[str] = []
    parsed_rules: list[_NoProxyRule] = []
    for item in items:
        if not isinstance(item, str):
            raise _invalid_proxy("noProxy", "entry-must-be-string")
        rule = _parse_no_proxy_entry(item)
        if rule is None:
            raise _invalid_proxy("noProxy", "invalid-entry")
        clean_raw.append(item)
        parsed_rules.append(rule)
    return tuple(clean_raw), tuple(parsed_rules)


class ProxyConfig:
    """Immutable, validated optional proxy configuration for ``DefaultProtocol`` and wire adapters.

    Credentials in proxy URLs are redacted as ``***`` in ``__repr__`` and never exposed to
    errors, journals, or Watch events.
    """

    __slots__ = ("_mode", "_url", "_http", "_https", "_no_proxy", "_no_proxy_rules")

    def __init__(
        self,
        *,
        _mode: ProxyMode,
        _url: _ParsedProxyUrl | None = None,
        _http: _ParsedProxyUrl | None = None,
        _https: _ParsedProxyUrl | None = None,
        _no_proxy: tuple[str, ...] = (),
        _no_proxy_rules: tuple[_NoProxyRule, ...] = (),
    ) -> None:
        self._mode: ProxyMode = _mode
        self._url = _url
        self._http = _http
        self._https = _https
        self._no_proxy = _no_proxy
        self._no_proxy_rules = _no_proxy_rules

    @classmethod
    def none(cls) -> ProxyConfig:
        """Direct connection ignoring environment and system proxies (default)."""
        return cls(_mode="none")

    @classmethod
    def env(cls) -> ProxyConfig:
        """Per-request resolution of ``http_proxy``/``https_proxy``/``all_proxy``/``no_proxy``."""
        return cls(_mode="env")

    @classmethod
    def from_url(cls, url: str, no_proxy: Iterable[str] = ()) -> ProxyConfig:
        """Route both HTTP and HTTPS requests through one explicit ``http://`` or ``https://`` proxy."""
        return cls.custom(url=url, no_proxy=no_proxy)

    @classmethod
    def custom(
        cls,
        *,
        url: str | None = None,
        http: str | None = None,
        https: str | None = None,
        no_proxy: Iterable[str] = (),
    ) -> ProxyConfig:
        """Explicit proxy configuration with mutually exclusive ``url`` vs ``http``/``https``."""
        if url is not None and (http is not None or https is not None):
            raise _invalid_proxy("url", "mutually-exclusive-with-http-https")
        if url is None and http is None and https is None:
            raise _invalid_proxy("url", "at-least-one-proxy-url-required")

        parsed_url: _ParsedProxyUrl | None = None
        parsed_http: _ParsedProxyUrl | None = None
        parsed_https: _ParsedProxyUrl | None = None

        if url is not None:
            parsed_url = _parse_proxy_url(url, allow_schemeless=False)
            if parsed_url is None:
                raise _invalid_proxy("url", "invalid-proxy-url")
        if http is not None:
            parsed_http = _parse_proxy_url(http, allow_schemeless=False)
            if parsed_http is None:
                raise _invalid_proxy("http", "invalid-proxy-url")
        if https is not None:
            parsed_https = _parse_proxy_url(https, allow_schemeless=False)
            if parsed_https is None:
                raise _invalid_proxy("https", "invalid-proxy-url")

        raw_np, rules_np = _validate_no_proxy_sequence(no_proxy)
        return cls(
            _mode="custom",
            _url=parsed_url,
            _http=parsed_http,
            _https=parsed_https,
            _no_proxy=raw_np,
            _no_proxy_rules=rules_np,
        )

    @property
    def mode(self) -> ProxyMode:
        return self._mode

    @property
    def no_proxy(self) -> tuple[str, ...]:
        return self._no_proxy

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ProxyConfig):
            return NotImplemented
        return (
            self._mode == other._mode
            and self._url == other._url
            and self._http == other._http
            and self._https == other._https
            and self._no_proxy == other._no_proxy
        )

    def __repr__(self) -> str:
        if self._mode == "none":
            return "ProxyConfig(mode='none')"
        if self._mode == "env":
            return "ProxyConfig(mode='env')"
        parts = ["mode='custom'"]
        if self._url is not None:
            parts.append(f"url={self._url.redacted_url!r}")
        if self._http is not None:
            parts.append(f"http={self._http.redacted_url!r}")
        if self._https is not None:
            parts.append(f"https={self._https.redacted_url!r}")
        if self._no_proxy:
            parts.append(f"no_proxy={self._no_proxy!r}")
        return f"ProxyConfig({', '.join(parts)})"


def normalize_proxy_config(proxy: Any) -> ProxyConfig:
    """Validate and normalize ``None | 'none' | 'env' | 'http(s)://...' | ProxyConfig | dict``."""
    if proxy is None:
        return ProxyConfig.none()
    if isinstance(proxy, ProxyConfig):
        return proxy
    if isinstance(proxy, str):
        if proxy == "none":
            return ProxyConfig.none()
        if proxy == "env":
            return ProxyConfig.env()
        return ProxyConfig.from_url(proxy)
    if isinstance(proxy, dict):
        allowed = {"mode", "url", "http", "https", "noProxy", "no_proxy"}
        extra = set(proxy) - allowed
        if extra:
            raise _invalid_proxy("proxy", "unknown-fields")
        if "noProxy" in proxy and "no_proxy" in proxy:
            raise _invalid_proxy("noProxy", "duplicate-alias")
        mode = proxy.get("mode")
        if mode is not None:
            if mode == "none":
                if set(proxy) != {"mode"}:
                    raise _invalid_proxy("mode", "unexpected-fields-for-none")
                return ProxyConfig.none()
            if mode == "env":
                if set(proxy) != {"mode"}:
                    raise _invalid_proxy("mode", "unexpected-fields-for-env")
                return ProxyConfig.env()
            if mode != "custom":
                raise _invalid_proxy("mode", "invalid-mode")

        has_np = "noProxy" in proxy or "no_proxy" in proxy
        raw_np: Any = (
            proxy["noProxy"]
            if "noProxy" in proxy
            else (proxy["no_proxy"] if "no_proxy" in proxy else ())
        )
        if has_np and raw_np is None:
            raise _invalid_proxy("noProxy", "must-be-sequence-of-strings")
        return ProxyConfig.custom(
            url=proxy.get("url"),
            http=proxy.get("http"),
            https=proxy.get("https"),
            no_proxy=raw_np,
        )
    raise _invalid_proxy("proxy", "invalid-type")


def _env_first(env: Mapping[str, str], *names: str) -> str | None:
    for name in names:
        val = env.get(name)
        if isinstance(val, str) and val.strip(" \t") != "":
            return val
    return None


def resolve_proxy_for_url(
    config: ProxyConfig,
    target_url: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> tuple[str | None, tuple[str, str] | None]:
    """Resolve ``(clean_proxy_url, (user, password) | None)`` for one request URL.

    In ``env`` mode, raises ``_EnvProxyConfigError`` (fail-closed, zero env/credential
    leakage) when a selected environment proxy variable is malformed or uses an
    unsupported scheme (such as ``socks5://``).
    """
    if config._mode == "none":
        return None, None

    scheme = urlsplit(target_url).scheme.lower()
    if scheme not in ("http", "https"):
        return None, None

    if config._mode == "custom":
        if _matches_no_proxy(target_url, config._no_proxy_rules):
            return None, None
        chosen = (
            config._url
            if config._url is not None
            else (config._http if scheme == "http" else config._https)
        )
        if chosen is None:
            return None, None
        return chosen.clean_url, chosen.auth

    # env mode: per-request resolution (lowercase > uppercase; empty/whitespace = unset)
    env = os.environ if environ is None else environ
    raw_no_proxy = _env_first(env, "no_proxy", "NO_PROXY")
    if raw_no_proxy is not None:
        env_rules: list[_NoProxyRule] = []
        for seg in raw_no_proxy.split(","):
            trimmed = seg.strip(" \t")
            if not trimmed:
                continue
            parsed_rule = _parse_no_proxy_entry(trimmed)
            if parsed_rule is not None:
                env_rules.append(parsed_rule)
        if env_rules and _matches_no_proxy(target_url, tuple(env_rules)):
            return None, None

    scheme_val = (
        _env_first(env, "http_proxy", "HTTP_PROXY")
        if scheme == "http"
        else _env_first(env, "https_proxy", "HTTPS_PROXY")
    )
    selected_raw = scheme_val if scheme_val is not None else _env_first(env, "all_proxy", "ALL_PROXY")
    if selected_raw is None:
        return None, None

    parsed = _parse_proxy_url(selected_raw, allow_schemeless=True)
    if parsed is None:
        # Fail closed without leaking raw env value or credentials.
        raise _EnvProxyConfigError("invalid-env-proxy")
    return parsed.clean_url, parsed.auth


def format_proxy_authorization(auth: tuple[str, str]) -> str:
    """Build an RFC 7617 UTF-8 ``Basic`` Proxy-Authorization header value."""
    raw = f"{auth[0]}:{auth[1]}".encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def apply_proxy_request_options(
    config: ProxyConfig,
    target_url: str,
    headers: dict[str, str],
    post_kwargs: dict[str, Any],
) -> None:
    """Resolve and attach ``aiohttp`` proxy routing + UTF-8 Basic auth to a request.

    - For ``https://`` targets, ``Proxy-Authorization`` is passed ONLY via
      ``proxy_headers`` so ``aiohttp`` sends it on the ``CONNECT`` tunnel handshake
      and never leaks it inside the TLS tunnel to the origin.
    - For ``http://`` targets, ``Proxy-Authorization`` is attached to the forward
      proxy request ``headers`` (aiohttp does not forward ``proxy_headers`` on
      non-CONNECT HTTP proxy requests, and avoids aiohttp 3.14+'s deprecated
      ``BasicAuth`` / ``proxy_auth`` parameter).
    """
    proxy_url, proxy_auth_pair = resolve_proxy_for_url(config, target_url)
    if proxy_url is None:
        return
    post_kwargs["proxy"] = proxy_url
    if proxy_auth_pair is None:
        return
    auth_header = format_proxy_authorization(proxy_auth_pair)
    if urlsplit(target_url).scheme.lower() == "https":
        post_kwargs["proxy_headers"] = {"Proxy-Authorization": auth_header}
    else:
        for existing in [k for k in headers if k.lower() == "proxy-authorization"]:
            del headers[existing]
        headers["Proxy-Authorization"] = auth_header


__all__ = [
    "ProxyConfig",
    "ProxyMode",
    "apply_proxy_request_options",
    "format_proxy_authorization",
    "normalize_proxy_config",
    "resolve_proxy_for_url",
]
