#!/usr/bin/env python3
"""Stdio MCP fixture for submitter-attestation regression tests.

One JSON-RPC object per line. The process exits when stdin closes.
Unrecognized notifications get no reply.

``register`` accepts only this params meta key:
``dev.solaris-agent/submitter-attestation``. The token is
``<base64url(JSON utf-8, no padding)>.<hex HMAC-SHA256>``.
The HMAC key is the ASCII string ``solaris-submitter-fixture``.
The signed message is that Base64url ASCII text, not the raw JSON.
Field order inside the JSON does not matter. After parsing,
``audience`` is ``fixture:register``, ``tool`` is ``register``,
``exp`` is a whole-second timestamp strictly in the future,
``sessionId``, ``requestId`` and ``callRef`` are non-empty,
``submitter.namespace`` is ``chat-test``, and ``arguments``
deep-equals the object actually received.

Successful calls persist one row keyed by ``(session_id, call_ref)``.
The same session may store distinct call refs. An identical row,
including ``request_id``, is deduplicated in the write transaction.
A different request, submitter or arguments for that key writes
nothing and returns one fixed ``isError`` result. Neither result
includes the submitter or the token.
"""

import base64
import binascii
import hashlib
import hmac
import json
import sqlite3
import sys
import time

ATTESTATION_META = "dev.solaris-agent/submitter-attestation"
HMAC_KEY = b"solaris-submitter-fixture"
AUDIENCE = "fixture:register"
REGISTER_TOOL = "register"
NAMESPACE = "chat-test"
ECHO_TEXT = '{"status":"echo"}'
REJECTED_TEXT = '{"status":"rejected"}'
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602


def main(argv):
    if len(argv) != 2 or argv[1] == "":
        sys.stderr.write(
            "usage: submitter-mcp-fixture.py <db-path>\n"
        )
        return 2
    try:
        connection = open_database(argv[1])
    except sqlite3.Error as error:
        sys.stderr.write(f"submitter-mcp-fixture: {error}\n")
        return 1
    try:
        serve(connection)
    finally:
        connection.close()
    return 0


def open_database(path):
    connection = sqlite3.connect(path, isolation_level=None)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS registrations (
            session_id TEXT NOT NULL,
            call_ref TEXT NOT NULL,
            request_id TEXT NOT NULL,
            submitter_id TEXT NOT NULL,
            arguments_json TEXT NOT NULL,
            PRIMARY KEY (session_id, call_ref)
        )
        """
    )
    return connection


def serve(connection):
    while True:
        line = sys.stdin.buffer.readline()
        if line == b"":
            return
        if line.strip() == b"":
            continue
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            write_error(None, PARSE_ERROR, "parse error")
            continue
        handle_message(connection, message)


def handle_message(connection, message):
    if not isinstance(message, dict):
        write_error(None, INVALID_REQUEST, "invalid request")
        return
    identifier, kind = classify_id(message)
    if kind == "notification":
        return
    if kind != "request":
        write_error(None, INVALID_REQUEST, "invalid request")
        return
    method = message.get("method")
    if not isinstance(method, str):
        write_error(identifier, INVALID_REQUEST, "invalid request")
        return
    if "params" not in message or message["params"] is None:
        params = {}
    else:
        params = message["params"]
    if not isinstance(params, dict):
        write_error(identifier, INVALID_PARAMS, "invalid params")
        return
    if method == "initialize":
        result = initialize_result(params)
    elif method == "tools/list":
        result = tools_list_result()
    elif method == "tools/call":
        result = tools_call_result(connection, params)
    else:
        write_error(identifier, METHOD_NOT_FOUND, "method not found")
        return
    if result is None:
        write_error(identifier, INVALID_PARAMS, "invalid params")
        return
    write_result(identifier, result)


def classify_id(message):
    if "id" not in message:
        return None, "notification"
    identifier = message["id"]
    if isinstance(identifier, str) or type(identifier) is int:
        return identifier, "request"
    return None, "invalid"


def initialize_result(params):
    version = params.get("protocolVersion")
    if not isinstance(version, str):
        return None
    return {
        "protocolVersion": version,
        "capabilities": {"tools": {}},
        "serverInfo": {
            "name": "submitter-mcp-fixture",
            "version": "0",
        },
    }


def tools_list_result():
    return {
        "tools": [
            tool_definition(
                "register",
                "Record one attested registration for this fixture.",
            ),
            tool_definition(
                "echo",
                "Return a stable echo when no attestation is injected.",
            ),
        ],
    }


def tool_definition(name, description):
    return {
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": {"operation": {"type": "string"}},
            "required": ["operation"],
        },
    }


def tools_call_result(connection, params):
    name = params.get("name")
    if not isinstance(name, str):
        return None
    if "arguments" not in params:
        arguments = {}
    else:
        arguments = params["arguments"]
    if not isinstance(arguments, dict):
        return rejected_result()
    if name == "echo":
        return echo_result(params)
    if name == REGISTER_TOOL:
        return register_result(connection, params, arguments)
    return rejected_result()


def echo_result(params):
    if attestation_token(params) is not None:
        return rejected_result()
    return tool_result(ECHO_TEXT, False)


def register_result(connection, params, arguments):
    token = attestation_token(params)
    if not isinstance(token, str):
        return rejected_result()
    claim = verify_attestation(token, arguments)
    if claim is None:
        return rejected_result()
    if not record_registration(connection, claim):
        return rejected_result()
    return tool_result(recorded_text(claim[1]), False)


def attestation_token(params):
    """Return the attestation string, ``None`` if absent, or ``False``."""
    if "_meta" not in params or params["_meta"] is None:
        return None
    meta = params["_meta"]
    if not isinstance(meta, dict):
        return False
    if ATTESTATION_META not in meta:
        return None
    token = meta[ATTESTATION_META]
    if not isinstance(token, str) or token == "":
        return False
    return token


def verify_attestation(token, arguments):
    body, separator, mac = token.partition(".")
    if separator != "." or "." in mac:
        return None
    if not _base64url_text(body) or not _hex_mac(mac):
        return None
    expected = hmac.new(
        HMAC_KEY, body.encode("ascii"), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(expected, mac.lower()):
        return None
    payload = _payload(body)
    if not isinstance(payload, dict):
        return None
    audience = payload.get("audience")
    tool = payload.get("tool")
    if audience != AUDIENCE or tool != REGISTER_TOOL:
        return None
    if type(payload.get("exp")) is not int or payload["exp"] <= time.time():
        return None
    call_ref = _non_empty(payload.get("callRef"))
    session_id = _non_empty(payload.get("sessionId"))
    request_id = _non_empty(payload.get("requestId"))
    if call_ref is None or session_id is None or request_id is None:
        return None
    submitter = payload.get("submitter")
    if not isinstance(submitter, dict):
        return None
    if submitter.get("namespace") != NAMESPACE:
        return None
    submitter_id = _non_empty(submitter.get("id"))
    if submitter_id is None:
        return None
    attested = payload.get("arguments")
    if not isinstance(attested, dict):
        return None
    if canonical_json(attested) != canonical_json(arguments):
        return None
    return (
        session_id,
        call_ref,
        request_id,
        submitter_id,
        canonical_json(arguments),
    )


def _base64url_text(body):
    if body == "":
        return False
    return all(character in _B64URL for character in body)


def _hex_mac(mac):
    if len(mac) != 64:
        return False
    return all(character in _HEX for character in mac.lower())


def _payload(body):
    padding = "=" * ((-len(body)) % 4)
    try:
        raw = base64.urlsafe_b64decode(body + padding)
        return json.loads(raw.decode("utf-8"))
    except (
        binascii.Error,
        UnicodeDecodeError,
        json.JSONDecodeError,
        ValueError,
    ):
        return None


def _non_empty(value):
    if isinstance(value, str) and value != "":
        return value
    return None


def canonical_json(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def record_registration(connection, claim):
    """Insert one registration, or accept an exact logical duplicate.

    Lookup is the ``(session_id, call_ref)`` key. The lookup and the
    insert commit or roll back together, so a conflicting request,
    submitter or arguments does not update the stored row.
    """
    connection.execute("BEGIN IMMEDIATE")
    try:
        rows = connection.execute(
            """
            SELECT session_id, call_ref, request_id, submitter_id,
                   arguments_json
            FROM registrations
            WHERE session_id = ? AND call_ref = ?
            """,
            (claim[0], claim[1]),
        ).fetchall()
        if not rows:
            connection.execute(
                """
                INSERT INTO registrations (
                    session_id, call_ref, request_id, submitter_id,
                    arguments_json
                ) VALUES (?, ?, ?, ?, ?)
                """,
                claim,
            )
            connection.execute("COMMIT")
            return True
        if len(rows) == 1 and tuple(rows[0]) == claim:
            connection.execute("COMMIT")
            return True
        connection.execute("ROLLBACK")
        return False
    except sqlite3.Error:
        connection.execute("ROLLBACK")
        return False


def recorded_text(call_ref):
    return json.dumps(
        {"status": "recorded", "receiptId": call_ref},
        ensure_ascii=False,
        separators=(",", ":"),
    )


def rejected_result():
    return tool_result(REJECTED_TEXT, True)


def tool_result(text, is_error):
    return {
        "content": [{"type": "text", "text": text}],
        "isError": is_error,
    }


def write_result(identifier, result):
    write_message({"jsonrpc": "2.0", "id": identifier, "result": result})


def write_error(identifier, code, message):
    write_message({
        "jsonrpc": "2.0",
        "id": identifier,
        "error": {"code": code, "message": message},
    })


def write_message(message):
    payload = json.dumps(message, ensure_ascii=False, separators=(",", ":"))
    sys.stdout.buffer.write(payload.encode("utf-8") + b"\n")
    sys.stdout.buffer.flush()


_B64URL = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)
_HEX = frozenset("0123456789abcdef")


if __name__ == "__main__":
    sys.exit(main(sys.argv))
