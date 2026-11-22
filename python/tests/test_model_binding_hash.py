"""Fingerprint contract for one selected provider/model binding."""

import re

import pytest

from solaris_agent.definitions.provider import model_binding_hash, validate_provider


_BASE_URL = "https://gateway.example.test/v1"
_ENTRY = {"id": "org/text", "contextTokens": 8192, "maxOutputTokens": 512}
_AUTH = {"scheme": "x-api-key", "credentialRef": "gateway-key"}


def _hash(provider):
    provider = validate_provider(provider)
    entry = provider["models"][0]
    return model_binding_hash(f"{provider['id']}/{entry['id']}", provider, entry)


def _provider(**overrides):
    return {
        "id": "gateway",
        "baseUrl": _BASE_URL,
        "auth": _AUTH,
        "models": [_ENTRY],
        **overrides,
    }


@pytest.mark.parametrize("endpoint", [{}, {"query": {}, "headers": {}}])
def test_explicit_defaults_and_empty_endpoint_maps_match_omission(endpoint):
    explicit = _provider(
        endpoint=endpoint,
        type="chat-completions",
        outputLimitField="max_completion_tokens",
        auth={"header": "X-API-Key", **_AUTH},
        models=[{"wireModelId": _ENTRY["id"], **_ENTRY}],
    )

    digest = _hash(_provider())
    assert re.fullmatch(r"[0-9a-f]{64}", digest)
    assert _hash(explicit) == digest


def test_mapping_order_and_header_name_case_are_equivalent():
    provider = _provider(
        endpoint={
            "query": {"api-version": "1", "地域": "東京"},
            "headers": {"X-Tenant": "Blue", "X-Region": "East"},
        },
        auth={"header": "Api-Key", **_AUTH},
    )
    reordered = {
        **dict(reversed(list(provider.items()))),
        "endpoint": {
            "headers": {"x-region": "East", "x-tenant": "Blue"},
            "query": {"地域": "東京", "api-version": "1"},
        },
        "auth": {"credentialRef": _AUTH["credentialRef"],
                 "scheme": _AUTH["scheme"], "header": "api-key"},
        "models": [dict(reversed(list(_ENTRY.items())))],
    }
    assert _hash(provider) == _hash(reordered)


@pytest.mark.parametrize("overrides", [
    pytest.param({"id": "other-gateway"}, id="full-model-key"),
    pytest.param({"baseUrl": "https://other.example.test/v1"}, id="host"),
    pytest.param({"baseUrl": _BASE_URL + "/"}, id="raw-url"),
    pytest.param({"endpoint": {"query": {"api-version": "2"}}}, id="query"),
    pytest.param({"endpoint": {"headers": {"X-Tenant": "Blue"}}}, id="headers"),
    pytest.param({"auth": {**_AUTH, "credentialRef": "new-ref"}}, id="credential-ref"),
    pytest.param({"auth": {**_AUTH, "scheme": "bearer"}}, id="auth-scheme"),
    pytest.param({"auth": {**_AUTH, "header": "Api-Key"}}, id="auth-header"),
    pytest.param({"outputLimitField": "max_tokens"}, id="output-limit-field"),
])
def test_gateway_binding_changes_change_the_fingerprint(overrides):
    assert _hash(_provider()) != _hash(_provider(**overrides))


def test_address_mode_changes_the_fingerprint_with_the_same_raw_url():
    exact = _provider(endpoint={"url": _BASE_URL})
    del exact["baseUrl"]

    assert _hash(_provider()) != _hash(exact)


@pytest.mark.parametrize("entry_changes", [
    {"wireModelId": "other-wire"},
    {"contextTokens": 4096},
    {"maxOutputTokens": 1024},
    {"streamByteLimit": 64 * 1024},
])
def test_selected_entry_changes_change_the_fingerprint(entry_changes):
    assert _hash(_provider()) != _hash(_provider(models=[{**_ENTRY, **entry_changes}]))


def test_unselected_catalog_changes_preserve_the_fingerprint():
    other_entry = {**_ENTRY, "id": "other", "wireModelId": _ENTRY["id"]}
    before = _provider(models=[_ENTRY, other_entry])
    after = _provider(models=[_ENTRY, {**other_entry, "maxOutputTokens": 64}])

    assert _hash(before) == _hash(after) == _hash(_provider())
