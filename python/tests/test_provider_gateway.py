"""Declaration contract for Chat Completions gateway options."""

import asyncio

import pytest

from solaris_agent import ServiceError, create_agent_server, define_generation_channel
from solaris_agent.definitions import validate_provider

from .fakes import FakeProtocol


_HTTP_OWNED_HEADERS = (
    "content-type", "accept", "host", "content-length", "transfer-encoding",
    "connection", "proxy-connection", "proxy-authorization", "keep-alive",
    "te", "trailer", "upgrade", "expect",
)
_BASE_URL = "https://gateway.example.test/v1"
_EXACT_URL = "https://gateway.example.test/team%2Fblue/complete"


class StringSubclass(str):
    pass


def _declaration(**options):
    return {
        "id": "prov",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
        **options,
    }


def _refuses(candidate, code):
    with pytest.raises(ServiceError) as raised:
        validate_provider(candidate)
    assert (raised.value.code, raised.value.status) == (code, 400)


def test_exact_gateway_declaration_keeps_values_and_copies_nested_maps():
    endpoint = {
        "url": _EXACT_URL,
        "query": {"api-version": "2026-11-03", "地区": "東京 &+", "empty": ""},
        "headers": {"X_Tenant-Id": "team blue"},
    }
    auth = {"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"}
    candidate = _declaration(endpoint=endpoint, auth=auth)
    checked = validate_provider(candidate)
    assert checked == candidate

    endpoint["url"] = _BASE_URL
    endpoint["query"]["empty"] = "changed"
    endpoint["headers"]["X_Tenant-Id"] = "changed"
    auth["header"] = "Other-Key"
    assert checked["endpoint"] == {
        "url": _EXACT_URL,
        "query": {"api-version": "2026-11-03", "地区": "東京 &+", "empty": ""},
        "headers": {"X_Tenant-Id": "team blue"},
    }
    assert checked["auth"]["header"] == "Api-Key"


@pytest.mark.parametrize("endpoint", [{}, {"query": {}, "headers": {"X-Tenant": "a"}}])
@pytest.mark.parametrize("auth_fields", [{}, {"header": "X-API-Key"}])
def test_base_url_accepts_optional_gateway_fields(endpoint, auth_fields):
    auth = {"scheme": "x-api-key", "credentialRef": "key", **auth_fields}
    candidate = _declaration(baseUrl=_BASE_URL, endpoint=endpoint, auth=auth)
    assert validate_provider(candidate) == candidate


@pytest.mark.parametrize("options", [
    {},
    {"endpoint": {"query": {"version": "1"}}},
    {"baseUrl": _BASE_URL, "endpoint": {"url": _EXACT_URL}},
    {"baseUrl": None, "endpoint": {"url": _EXACT_URL}},
    {"baseUrl": _BASE_URL, "endpoint": {"url": None}},
    {"baseUrl": "https://gateway.example.test/\ud800"},
])
def test_address_selection_requires_one_valid_address(options):
    _refuses(_declaration(**options), "invalid-provider-url")


@pytest.mark.parametrize("url", [
    None, 42, "", "//gateway.example.test/complete", "ftp://gateway.example.test/",
    "https://gateway.example.test:65536/", "https://[::1",
    "https://user@gateway.example.test/", "https://@gateway.example.test/",
    f"{_EXACT_URL}?x=1", f"{_EXACT_URL}?", f"{_EXACT_URL}#part", f"{_EXACT_URL}#",
    f"{_EXACT_URL}\n", f"{_EXACT_URL}%zz", f"{_EXACT_URL}/\ud800",
])
def test_exact_url_applies_provider_address_validation(url):
    _refuses(_declaration(endpoint={"url": url}), "invalid-provider-url")


@pytest.mark.parametrize("endpoint", [
    None, [], "endpoint", {"path": "/complete"}, {"URL": _EXACT_URL}, {1: "v"},
    {StringSubclass("query"): {"version": "1"}},
])
def test_endpoint_requires_an_object_with_known_keys(endpoint):
    _refuses(_declaration(baseUrl=_BASE_URL, endpoint=endpoint), "invalid-endpoint")


@pytest.mark.parametrize("query", [
    None, [("version", "1")], "version=1",
    {"": "x"}, {1: "v"}, {"version": 1}, {b"version": "1"}, {"version": b"1"},
    {StringSubclass("version"): "1"}, {"version": StringSubclass("1")},
    {"\ud800": "value"}, {"key": "\udfff"},
])
def test_query_requires_nonempty_utf8_string_keys_and_utf8_string_values(query):
    _refuses(_declaration(baseUrl=_BASE_URL, endpoint={"query": query}), "invalid-endpoint")


@pytest.mark.parametrize("headers", [
    None, [("X-Tenant", "a")], "X-Tenant: a",
    {1: "tenant"}, {"": "tenant"}, {"X Tenant": "tenant"},
    {"X:Tenant": "tenant"}, {"X-Ténant": "tenant"}, {"X-Tenant\n": "tenant"},
    {StringSubclass("X-Tenant"): "tenant"}, {"X-Tenant": StringSubclass("tenant")},
    {"X-Tenant": "a", "x-tenant": "b"},
])
def test_headers_require_ascii_field_names_unique_regardless_of_case(headers):
    _refuses(_declaration(baseUrl=_BASE_URL, endpoint={"headers": headers}), "invalid-endpoint")


@pytest.mark.parametrize("value", [
    None, 42, b"tenant", "", " tenant", "tenant ", "team\tblue",
    "tenant\r\nblue", "tenant\n", "tenant\x00", "tenant\x7f", "té", "\ud800",
])
def test_header_value_requires_printable_ascii_without_surrounding_spaces(value):
    endpoint = {"headers": {"X-Tenant": value}}
    _refuses(_declaration(baseUrl=_BASE_URL, endpoint=endpoint), "invalid-endpoint")


@pytest.mark.parametrize("name", (*_HTTP_OWNED_HEADERS, "authorization", "x-api-key", "api-key"))
def test_static_headers_cannot_shadow_managed_headers(name):
    endpoint = {"url": _EXACT_URL, "headers": {name.upper(): "tenant"}}
    auth = {"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"}
    _refuses(_declaration(endpoint=endpoint, auth=auth), "invalid-endpoint")


@pytest.mark.parametrize("name", (*_HTTP_OWNED_HEADERS, "authorization", "cookie", "set-cookie"))
def test_custom_auth_name_cannot_use_reserved_headers(name):
    auth = {"scheme": "x-api-key", "credentialRef": "key", "header": name.upper()}
    _refuses(_declaration(baseUrl=_BASE_URL, auth=auth), "invalid-auth")


@pytest.mark.parametrize("header", [None, 1, "", "Api Key", "Api:Key", "Api-Key\n", "clé"])
def test_custom_auth_header_requires_an_ascii_field_name(header):
    auth = {"scheme": "x-api-key", "credentialRef": "key", "header": header}
    _refuses(_declaration(baseUrl=_BASE_URL, auth=auth), "invalid-auth")


@pytest.mark.parametrize("auth", [
    {"scheme": "bearer", "credentialRef": "key", "header": "Api-Key"},
    {"scheme": "x-api-key", "header": "Api-Key"},
    {"scheme": "x-api-key", "credentialRef": "", "header": "Api-Key"},
    {"scheme": "basic", "credentialRef": "key", "header": "Api-Key"},
    {"scheme": "bearer", "credentialRef": "key", "headers": {}},
])
def test_custom_header_still_requires_x_api_key_scheme_and_credential_ref(auth):
    _refuses(_declaration(baseUrl=_BASE_URL, auth=auth), "invalid-auth")


def _assemble(candidate, data_dir, protocol):
    channel = define_generation_channel(
        name="gen", version="1", model="prov/text", instructions="Answer briefly.",
    )
    return create_agent_server(
        data_dir=data_dir, channels=[channel], providers=[candidate],
        authorize=lambda _access: True,
        resolve_credential=lambda _principal, _ref: "unused",
        protocol=protocol,
    )


def test_server_accepts_the_gateway_declaration(tmp_path):
    candidate = _declaration(
        endpoint={"url": _EXACT_URL, "query": {"api-version": "2026-11-03"}},
        auth={"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"},
    )
    data_dir = tmp_path / "data"
    protocol = FakeProtocol()
    server = _assemble(candidate, data_dir, protocol)
    try:
        assert data_dir.is_dir()
        assert protocol.calls == 0
    finally:
        asyncio.run(server.close())


@pytest.mark.parametrize(("options", "code"), [
    ({"baseUrl": _BASE_URL, "endpoint": {"url": _EXACT_URL}}, "invalid-provider-url"),
    ({"endpoint": {"url": _EXACT_URL, "headers": {"X-Tenant": "team\nblue"}}}, "invalid-endpoint"),
    ({"endpoint": {"url": _EXACT_URL, "headers": {"API-KEY": "tenant"}},
      "auth": {"scheme": "x-api-key", "credentialRef": "key", "header": "Api-Key"}}, "invalid-endpoint"),
    ({"endpoint": {"url": _EXACT_URL},
      "auth": {"scheme": "bearer", "credentialRef": "key", "header": "Api-Key"}}, "invalid-auth"),
])
def test_invalid_gateway_is_refused_before_storage_or_network(options, code, tmp_path):
    data_dir = tmp_path / "data"
    protocol = FakeProtocol()
    with pytest.raises(ServiceError) as raised:
        _assemble(_declaration(**options), data_dir, protocol)
    assert (raised.value.code, raised.value.status) == (code, 400)
    assert not data_dir.exists()
    assert protocol.calls == 0
