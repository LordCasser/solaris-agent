"""A8-Python: the declared baseUrl admits exactly the root contract's set.

`/openspec/specs/model-catalog/spec.md` (Requirement "baseUrl 的可观察取值集合")
fixes one accepted surface for all three languages. An address outside it must be
refused at declaration time as `invalid-provider-url`, so address composition in
the protocol layer never sees it; an admitted address is used exactly as declared.
"""

import tempfile
import unittest
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from uuid import uuid4

from solaris_agent import ServiceError, create_agent_server, define_generation_channel
from solaris_agent.definitions import validate_provider

from .fakes import FakeProtocol, PRINCIPAL


def _declaration(base_url):
    """One host-authored provider declaration with an arbitrary baseUrl."""
    return {
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    }


def _refuse(test, base_url):
    """Assert one declaration is refused as `invalid-provider-url` (400)."""
    with test.assertRaises(ServiceError) as raised:
        validate_provider(_declaration(base_url))
    test.assertEqual((raised.exception.code, raised.exception.status),
                     ("invalid-provider-url", 400), repr(base_url))


class AcceptedBaseUrlTests(unittest.TestCase):
    """Legal addresses are admitted and kept verbatim for composition."""

    def test_http_and_https_addresses_are_admitted_verbatim(self):
        for base_url in ("https://api.example.test/v1",
                         "http://127.0.0.1:8080/v1",
                         "https://api.example.test/v1/",
                         "https://[::1]:8080/v1",
                         "https://api.example.test",
                         "http://api.example.test/v1//",
                         "HTTPS://EXAMPLE.TEST/V1",
                         "https://api.example.test/v1%20",
                         "https://api.example.test/v1%2F",
                         "https://api.example.test/v1;p",
                         "https://api.example.test:65535/v1"):
            with self.subTest(base_url=base_url):
                provider = validate_provider(_declaration(base_url))
                self.assertEqual(provider["baseUrl"], base_url)

    def test_an_admitted_address_composes_the_declared_path(self):
        # The protocol layer resolves "chat/completions" against the raw string
        # (`llm/chat_completions.py`), so admission must imply composition is total
        # and keeps the declared authority and path prefix.
        for base_url in ("https://api.example.test/v1",
                         "http://127.0.0.1:8080/v1",
                         "https://api.example.test/v1/",
                         "https://api.example.test",
                         "HTTPS://EXAMPLE.TEST/V1"):
            with self.subTest(base_url=base_url):
                declared = validate_provider(_declaration(base_url))["baseUrl"]
                self.assertEqual(declared, base_url)
                parsed = urlsplit(declared)
                composed = urlsplit(urljoin(declared.rstrip("/") + "/",
                                            "chat/completions"))
                self.assertEqual(composed.scheme, parsed.scheme)
                self.assertEqual(composed.netloc, parsed.netloc)
                self.assertEqual(composed.path,
                                 parsed.path.rstrip("/") + "/chat/completions")
                self.assertEqual((composed.query, composed.fragment), ("", ""))


class ControlCharacterTests(unittest.TestCase):
    """U+0000-U+0020 is refused wherever it sits: RFC 3986 forbids it."""

    def test_a_c0_control_or_space_is_refused(self):
        for base_url in ("http://h ",
                         "http://h\x1f",
                         " http://api.example.test/v1",
                         "http://api.example.test/v1\t",
                         "http://api.example.test/v1\n",
                         "http://api.example.test/v1\r",
                         "http://api.example.test/v1\x00",
                         "http://exam\x01ple.test/v1",
                         " "):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_control_character_in_the_authority_is_refused(self):
        # `urlsplit` keeps the space in `http://h ` under `netloc` but the raw
        # composition hands the protocol a host with a trailing space, so the
        # admitted address and the used address would differ.
        _refuse(self, "http://h ")
        _refuse(self, "http://h\u001f")


class IllegalCharacterTests(unittest.TestCase):
    """The contract's fallback clause: characters RFC 3986 has no production for.

    `urlsplit` keeps them and `urljoin` hands them to `yarl`, which raises
    `InvalidUrlClientError` for a backslash authority and `UnicodeEncodeError`
    for a C1 character; the protocol layer folds both into a retryable
    `transport` failure. Decided on the raw string, because parsing repairs the
    illegal escape (`http://h%41` would read back as `http://ha`).
    """

    def test_a_backslash_is_refused(self):
        # A backslash reaches the wire as a different address than declared:
        # `yarl` rejects it in the authority and treats it as a separator in
        # the path.
        for base_url in ("http://h\\evil/v1", "http://h/v1\\", "http://h\\evil\\v1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_del_character_is_refused(self):
        for base_url in ("http://h\x7f/v1", "http://h/v1\x7f", "http://h\x7f"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_c1_control_is_refused(self):
        for base_url in ("http://h\x80/v1", "http://h\x9f/v1",
                         "http://h/v1\x80", "http://h/v1\x9f"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_non_breaking_space_is_refused(self):
        for base_url in ("http://h\xa0/v1", "http://h/v1\xa0", "https://h\xa0"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_an_illegal_percent_escape_is_refused(self):
        # `%` opens an escape; anything but two hex digits is illegal, and a
        # dangling `%` at the end is illegal too. Both survive composition.
        for base_url in ("http://h%zz/v1", "http://h/v1%zz", "http://h/v1%",
                         "http://h/v1%2", "http://h/v1%2G", "http://h/v1%g2"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_legal_percent_escape_is_admitted_verbatim(self):
        # The guard is about escaping form, not about decoding: a valid escape
        # stays as written and is neither decoded nor re-encoded.
        for base_url in ("https://api.example.test/v1%20",
                         "https://api.example.test/v1%41",
                         "https://api.example.test/v1%2F",
                         "https://api.example.test/v1%2f",
                         "https://api.example.test/a%20b%2Fc"):
            with self.subTest(base_url=base_url):
                provider = validate_provider(_declaration(base_url))
                self.assertEqual(provider["baseUrl"], base_url)

    def test_an_admitted_address_with_an_escape_composes_unchanged(self):
        # Admission implies composition is total and keeps the declared path,
        # escape included — the reason the fallback clause exists at all.
        for base_url in ("https://api.example.test/v1%20",
                         "https://api.example.test/v1%41"):
            with self.subTest(base_url=base_url):
                declared = validate_provider(_declaration(base_url))["baseUrl"]
                self.assertEqual(declared, base_url)
                composed = urljoin(declared.rstrip("/") + "/", "chat/completions")
                self.assertEqual(composed,
                                 base_url + "/chat/completions")
                self.assertEqual(urlsplit(composed).path,
                                 urlsplit(base_url).path + "/chat/completions")


class QueryAndFragmentTests(unittest.TestCase):
    """A query or fragment — including an empty one — is refused."""

    def test_an_empty_query_or_fragment_is_refused(self):
        for base_url in ("https://h/v1?", "https://h/v1#", "https://h?#", "https://h?"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_non_empty_query_or_fragment_is_refused(self):
        for base_url in ("https://h/v1?key=1", "https://h/v1#frag"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)


class UserinfoTests(unittest.TestCase):
    """userinfo — including an empty user — is refused."""

    def test_userinfo_is_refused(self):
        for base_url in ("https://user@h/v1",
                         "https://u:***@h/v1",
                         "http://@h/",
                         "http://user:@h/v1",
                         "http://:pass@h/v1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)


class AuthorityAndPortTests(unittest.TestCase):
    """A missing authority and an unusable port are refused (unchanged behaviour)."""

    def test_a_missing_authority_is_refused(self):
        for base_url in ("http:/example",
                         "//h/v1",
                         "example.test/v1",
                         "https://",
                         "https://:8443/v1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_an_out_of_range_or_non_numeric_port_is_refused(self):
        for base_url in ("https://h:65536/v1",
                         "https://h:99999/v1",
                         "https://h:abc/v1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)


class UnusableAddressTests(unittest.TestCase):
    """A non-http scheme, an unparseable value and a non-string are refused."""

    def test_a_non_http_scheme_is_refused(self):
        for base_url in ("ftp://h/v1",
                         "file:///tmp/v1",
                         "javascript:alert(1)",
                         "data:text/plain,v1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_an_unparseable_or_empty_value_is_refused(self):
        for base_url in ("", "not a url", "://x", "http://[::1"):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)

    def test_a_non_string_is_refused(self):
        for base_url in (None, 42, {}, [], ["http://h/v1"]):
            with self.subTest(base_url=base_url):
                _refuse(self, base_url)


class DeclarationOrderTests(unittest.TestCase):
    """The address defect outranks the later declaration checks."""

    def test_a_bad_base_url_outranks_auth_and_models(self):
        candidate = _declaration("ftp://h/v1")
        candidate["auth"] = {"scheme": "nope", "credentialRef": ""}
        candidate["models"] = []
        with self.assertRaises(ServiceError) as raised:
            validate_provider(candidate)
        self.assertEqual(raised.exception.code, "invalid-provider-url")


class AssemblyReachabilityTests(unittest.IsolatedAsyncioTestCase):
    """Assembly refuses before any directory or network work."""

    async def asyncSetUp(self):
        self._temp = tempfile.TemporaryDirectory(prefix="solaris-baseurl-")
        self.data_dir = Path(self._temp.name) / "data"

    async def asyncTearDown(self):
        self._temp.cleanup()

    def test_assembly_refuses_before_creating_the_data_directory(self):
        protocol = FakeProtocol()
        for index, base_url in enumerate((
                "http://h ",
                "https://h/v1?",
                "https://h/v1#",
                "http://@h/",
                "http:/example",
                "https://h:65536/v1",
                None)):
            with self.subTest(base_url=base_url):
                # One fresh directory per address: a refusal must create nothing,
                # and no earlier iteration may decide this one's assertion.
                data_dir = Path(self._temp.name) / f"data-{index}"
                channel = define_generation_channel(
                    name="gen", version="1", model="prov/text",
                    instructions="Answer briefly.")
                with self.assertRaises(ServiceError) as raised:
                    create_agent_server(
                        data_dir=data_dir, channels=[channel],
                        providers=[_declaration(base_url)],
                        authorize=lambda _access: True,
                        resolve_credential=lambda _principal, _ref: "secret",
                        protocol=protocol)
                self.assertEqual(raised.exception.code, "invalid-provider-url")
                self.assertFalse(data_dir.exists())
        self.assertEqual(protocol.calls, 0)

    async def test_an_admitted_address_reaches_the_protocol_verbatim(self):
        # The refusal is confined to the illegal set: a legal declaration still
        # assembles and dispatches, and the protocol receives the declared string.
        protocol = FakeProtocol(text="answer")
        channel = define_generation_channel(
            name="gen", version="1", model="prov/text",
            instructions="Answer briefly.")
        base_url = "https://api.example.test/v1/"
        server = create_agent_server(
            data_dir=self.data_dir, channels=[channel],
            providers=[_declaration(base_url)],
            authorize=lambda _access: True,
            resolve_credential=lambda _principal, _ref: "secret",
            protocol=protocol)
        try:
            session = server.create_session(channel="gen", session_id=str(uuid4()),
                                            principal=PRINCIPAL)
            submission = await session.submit(request_id="r1", content="hello")
            self.assertEqual((await submission.wait())["status"], "completed")
        finally:
            await server.close()
        self.assertEqual(protocol.calls, 1)
        self.assertEqual(protocol.requests[0]["provider"]["baseUrl"], base_url)