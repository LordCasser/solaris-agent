"""Pure local deterministic 3-mode ``recall_context`` engine (zero regex, 64-bit integer BM25F, terminal self-capping).

Layer 4 pure module (no network, no LLM calls, no regex):
- Pure Unicode scalar codepoint tokenizer (explicit CJK/word scalar ranges, zero ``isalnum()``,
  ASCII-only lowercase, ``_`` / camelCase / digit identifier splitting, CJK 2-gram ``1000`` + unigram ``350``).
- 64-bit pure integer fixed-point 4-field BM25F (``user(30) > sig(22) > assistant(18) > tool(10)``,
  ``K1_M = 1200``, ``B_M = 750``, per-term ``max(1, ...)``, recency ``1000..1150``, 16-entry ``LOG2_FRAC_1E4`` lookup).
- 5-part watermark snapshot cursor ``rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`` immune to concurrent
  background compaction and explicit ``stale-cursor`` detection across branch ``rewind`` + lineage replacement.
- Range mode with ``in_active_context`` stubs for live ``keep``/``RawTail`` units, full tool
  causality metadata (``callId``/``callRef``/``isError``/``event``/``artifactRef``/``toolCalls``),
  UTF-8 head/tail folding with ``resumeOffset``, and 4-rung escalation ladder (including Rung 4
  ultra-wide single-step safety valve).
- MessageSlice mode sharing the unified unescaped raw UTF-8 byte coordinate space across
  inline messages, ``p1.`` continuation artifacts, and authoritative ``callId`` ``rawArguments``.
"""

from __future__ import annotations

import base64
from collections.abc import Mapping
import hashlib
import hmac
import json
from pathlib import Path
from typing import Any

from ...definitions.profile import (
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    DEFAULT_RECALL_MAX_PAGE_BYTES,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_RECALL_MAX_PAGE_BYTES,
)
from ...errors import ServiceError
from ...records.conversation import message_key
from ...util.json_copy import sanitize_utf8, serialized_inner_json_bytes, utf8_codepoint_prefix
from ..tools.evidence import (
    align_utf8_end,
    align_utf8_start,
    read_verified_artifact_bytes,
    utf8_char_end,
)
from .units import build_all_leaf_units

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

MAX_SAFE_INT = 9_007_199_254_740_991

LOG2_FRAC_1E4: tuple[int, ...] = (
    0,
    875,
    1699,
    2479,
    3219,
    3923,
    4594,
    5236,
    5850,
    6439,
    7004,
    7549,
    8074,
    8580,
    9069,
    9542,
    10000,
)

# 4-field BM25F weights and fixed-point parameters (milli-scaled)
FIELD_WEIGHTS: dict[str, int] = {
    "user": 30,
    "sig": 22,
    "assistant": 18,
    "tool": 10,
}
FIELD_ORDER: tuple[str, ...] = ("user", "sig", "assistant", "tool")
K1_M = 1200
B_M = 750

ECHO_TOOL_NAMES: frozenset[str] = frozenset({"recall_context", "read_artifact"})

DEFAULT_SEARCH_LIMIT = 8
MAX_SEARCH_LIMIT = 20
DEFAULT_RANGE_LIMIT = 8
MAX_RANGE_LIMIT = 20
MAX_QUERY_SERIALIZED_BYTES = 512

# Default `detail: "compact"` folding thresholds & head/tail splits (UTF-8 bytes)
COMPACT_TOOL_FOLD_THRESHOLD = 1_152
COMPACT_TOOL_HEAD_BYTES = 896
COMPACT_TOOL_TAIL_BYTES = 256

COMPACT_PROSE_FOLD_THRESHOLD = 4_224
COMPACT_PROSE_HEAD_BYTES = 3_072
COMPACT_PROSE_TAIL_BYTES = 1_152

ALLOWED_MODES: list[str] = ["query", "startUnitId", "messageIndex"]
_ALL_RECALL_KEYS: frozenset[str] = frozenset({
    "query",
    "cursor",
    "startUnitId",
    "endUnitId",
    "detail",
    "messageIndex",
    "callId",
    "offset",
    "limit",
})
_SEARCH_KEYS: frozenset[str] = frozenset({"query", "cursor", "limit"})
_RANGE_KEYS: frozenset[str] = frozenset({"startUnitId", "endUnitId", "detail", "limit"})
_SLICE_KEYS: frozenset[str] = frozenset({"messageIndex", "callId", "offset", "limit"})

_BASE36_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyz"
_BASE36_SET: frozenset[str] = frozenset(_BASE36_ALPHABET)
_B64URL_SET: frozenset[str] = frozenset(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
)


# ---------------------------------------------------------------------------
# Terminal Page Budget
# ---------------------------------------------------------------------------

def compute_effective_recall_budget(
    *,
    configured_max: int = DEFAULT_RECALL_MAX_PAGE_BYTES,
    effective_tool_limit: int = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    batch_size: int = 1,
    recall_batch_count: int = 1,
    remaining_input_tokens: int | None = None,
) -> int:
    """Compute batch-aware terminal page budget strictly bounding ``serialized_inner_json_bytes``."""
    batch_cap_per_call = max(
        MIN_BATCH_PER_CALL_OUTPUT_BYTES,
        BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES // max(1, batch_size),
    )
    hard_ceiling = min(configured_max, effective_tool_limit, batch_cap_per_call)
    floor_bytes = min(MIN_RECALL_MAX_PAGE_BYTES, hard_ceiling)
    if remaining_input_tokens is None:
        return hard_ceiling
    window_share = (max(0, remaining_input_tokens) * 3) // (4 * max(1, recall_batch_count))
    return max(floor_bytes, min(hard_ceiling, window_share))


# ---------------------------------------------------------------------------
# Strict Mutually Exclusive Argument Parsing
# ---------------------------------------------------------------------------

def _is_safe_nonneg_int(val: Any) -> bool:
    return type(val) is int and 0 <= val <= MAX_SAFE_INT


def _is_safe_pos_int(val: Any) -> bool:
    return type(val) is int and 1 <= val <= MAX_SAFE_INT


def parse_recall_arguments(raw: Any) -> dict[str, Any]:
    """Validate flat 3-mode ``recall_context`` arguments, rejecting bools, unknown keys, and cross-mode conflicts."""
    if not isinstance(raw, dict):
        raise ServiceError(
            "invalid-arguments",
            400,
            {"reason": "arguments-must-be-object", "allowedModes": list(ALLOWED_MODES)},
        )

    unexpected = sorted(k for k in raw if k not in _ALL_RECALL_KEYS)
    if unexpected:
        raise ServiceError(
            "invalid-arguments",
            400,
            {
                "reason": "unexpected-keys",
                "unexpectedKeys": unexpected,
                "allowedModes": list(ALLOWED_MODES),
            },
        )

    primaries = [k for k in ("query", "startUnitId", "messageIndex") if k in raw]
    if len(primaries) == 0:
        raise ServiceError(
            "invalid-arguments",
            400,
            {"reason": "missing-mode", "allowedModes": list(ALLOWED_MODES)},
        )
    if len(primaries) > 1:
        raise ServiceError(
            "invalid-arguments",
            400,
            {
                "reason": "conflicting-modes",
                "conflictingFields": primaries,
                "allowedModes": list(ALLOWED_MODES),
            },
        )

    primary = primaries[0]
    if primary == "query":
        conflicts = sorted(k for k in raw if k not in _SEARCH_KEYS)
        if conflicts:
            raise ServiceError(
                "invalid-arguments",
                400,
                {
                    "reason": "conflicting-fields",
                    "mode": "search",
                    "conflictingFields": conflicts,
                    "allowedModes": list(ALLOWED_MODES),
                },
            )
        q = raw["query"]
        if not isinstance(q, str) or not q.strip():
            raise ServiceError("invalid-arguments", 400, {"field": "query", "reason": "invalid-query"})
        q_clean = q.strip()
        if serialized_inner_json_bytes(q_clean) > MAX_QUERY_SERIALIZED_BYTES:
            raise ServiceError("invalid-arguments", 400, {"field": "query", "reason": "invalid-query"})
        out: dict[str, Any] = {"mode": "search", "query": q_clean}
        if "cursor" in raw:
            c = raw["cursor"]
            if not isinstance(c, str) or not c.strip():
                raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
            out["cursor"] = c.strip()
        if "limit" in raw:
            lim = raw["limit"]
            if not _is_safe_pos_int(lim):
                raise ServiceError("invalid-arguments", 400, {"field": "limit", "reason": "invalid-limit"})
            out["limit"] = min(lim, MAX_SEARCH_LIMIT)
        else:
            out["limit"] = DEFAULT_SEARCH_LIMIT
        return out

    if primary == "startUnitId":
        conflicts = sorted(k for k in raw if k not in _RANGE_KEYS)
        if conflicts:
            raise ServiceError(
                "invalid-arguments",
                400,
                {
                    "reason": "conflicting-fields",
                    "mode": "range",
                    "conflictingFields": conflicts,
                    "allowedModes": list(ALLOWED_MODES),
                },
            )
        start_uid = raw["startUnitId"]
        if not isinstance(start_uid, str) or not start_uid.strip():
            raise ServiceError("invalid-arguments", 400, {"field": "startUnitId", "reason": "invalid-unit-id"})
        start_clean = start_uid.strip()
        if "endUnitId" in raw:
            end_uid = raw["endUnitId"]
            if not isinstance(end_uid, str) or not end_uid.strip():
                raise ServiceError("invalid-arguments", 400, {"field": "endUnitId", "reason": "invalid-unit-id"})
            end_clean = end_uid.strip()
        else:
            end_clean = start_clean
        detail = raw.get("detail", "compact")
        if not isinstance(detail, str) or detail not in ("compact", "full"):
            raise ServiceError("invalid-arguments", 400, {"field": "detail", "reason": "invalid-detail"})
        if "limit" in raw:
            lim = raw["limit"]
            if not _is_safe_pos_int(lim):
                raise ServiceError("invalid-arguments", 400, {"field": "limit", "reason": "invalid-limit"})
            eff_lim = min(lim, MAX_RANGE_LIMIT)
        else:
            eff_lim = DEFAULT_RANGE_LIMIT
        return {
            "mode": "range",
            "startUnitId": start_clean,
            "endUnitId": end_clean,
            "detail": detail,
            "limit": eff_lim,
        }

    # primary == "messageIndex"
    conflicts = sorted(k for k in raw if k not in _SLICE_KEYS)
    if conflicts:
        raise ServiceError(
            "invalid-arguments",
            400,
            {
                "reason": "conflicting-fields",
                "mode": "message_slice",
                "conflictingFields": conflicts,
                "allowedModes": list(ALLOWED_MODES),
            },
        )
    msg_idx = raw["messageIndex"]
    if not _is_safe_nonneg_int(msg_idx):
        raise ServiceError("invalid-arguments", 400, {"field": "messageIndex", "reason": "invalid-message-index"})
    out = {"mode": "message_slice", "messageIndex": msg_idx, "offset": 0, "limit": None}
    if "callId" in raw:
        cid_val = raw["callId"]
        if not isinstance(cid_val, str) or not cid_val.strip():
            raise ServiceError("invalid-arguments", 400, {"field": "callId", "reason": "invalid-call-id"})
        out["callId"] = cid_val.strip()
    if "offset" in raw:
        off = raw["offset"]
        if not _is_safe_nonneg_int(off):
            raise ServiceError("invalid-arguments", 400, {"field": "offset", "reason": "invalid-offset"})
        out["offset"] = off
    if "limit" in raw:
        lim = raw["limit"]
        if not _is_safe_pos_int(lim):
            raise ServiceError("invalid-arguments", 400, {"field": "limit", "reason": "invalid-limit"})
        out["limit"] = lim
    return out


# ---------------------------------------------------------------------------
# Pure-Codepoint Zero-Regex Tokenizer
# ---------------------------------------------------------------------------

def is_cjk_scalar(cp: int) -> bool:
    """True for explicit CJK/Kana/Hangul Unicode scalar ranges."""
    return (
        (0x3040 <= cp <= 0x30FF)
        or (0x31F0 <= cp <= 0x31FF)
        or (0x3400 <= cp <= 0x4DBF)
        or (0x4E00 <= cp <= 0x9FFF)
        or (0xAC00 <= cp <= 0xD7AF)
        or (0xF900 <= cp <= 0xFAFF)
        or (0x20000 <= cp <= 0x323AF)
    )


def ascii_lower(s: str) -> str:
    """Pure ASCII-only lowercase (``A-Z`` -> ``a-z``), preserving byte offsets 1:1."""
    out: list[str] = []
    for ch in s:
        cp = ord(ch)
        if 0x41 <= cp <= 0x5A:
            out.append(chr(cp + 32))
        else:
            out.append(ch)
    return "".join(out)


def _is_ascii_upper(cp: int) -> bool:
    return 0x41 <= cp <= 0x5A


def _is_ascii_lower(cp: int) -> bool:
    return 0x61 <= cp <= 0x7A


def _is_ascii_alpha(cp: int) -> bool:
    return (0x41 <= cp <= 0x5A) or (0x61 <= cp <= 0x7A)


def _is_ascii_digit(cp: int) -> bool:
    return 0x30 <= cp <= 0x39


def is_word_scalar(cp: int) -> bool:
    """True for explicit Class B word scalars (zero stdlib Unicode database / ``isalnum()`` drift)."""
    if is_cjk_scalar(cp):
        return False
    if cp < 0x80:
        return (
            (0x30 <= cp <= 0x39)
            or (0x41 <= cp <= 0x5A)
            or (0x61 <= cp <= 0x7A)
            or cp == 0x5F
        )
    return (
        (0x00C0 <= cp <= 0x02AF and cp != 0x00D7 and cp != 0x00F7)
        or (0x0370 <= cp <= 0x052F)
        or (0x0590 <= cp <= 0x06FF)
        or (0x0900 <= cp <= 0x0DFF)
        or (0x0E00 <= cp <= 0x0FFF)
        or (0x1E00 <= cp <= 0x1FFF)
    )


def _split_ascii_camel_and_digits(seg: str) -> list[str]:
    if not seg:
        return []
    parts: list[str] = []
    n = len(seg)
    start = 0
    for i in range(1, n):
        prev = ord(seg[i - 1])
        curr = ord(seg[i])
        split = False
        if _is_ascii_lower(prev) and _is_ascii_upper(curr):
            split = True
        elif _is_ascii_upper(prev) and _is_ascii_upper(curr) and (i + 1 < n) and _is_ascii_lower(ord(seg[i + 1])):
            split = True
        elif (_is_ascii_alpha(prev) and _is_ascii_digit(curr)) or (_is_ascii_digit(prev) and _is_ascii_alpha(curr)):
            split = True
        if split:
            parts.append(ascii_lower(seg[start:i]))
            start = i
    parts.append(ascii_lower(seg[start:n]))
    return parts


def tokenize_text(text: str) -> list[tuple[str, int]]:
    """Zero-regex, zero-``isalnum()`` pure-codepoint weighted tokenizer returning ``[(term, weight), ...]``.

    - Class A explicit CJK scalar runs:
      - length 1 -> ``[(c, 1000)]``
      - length ``m >= 2`` -> 2-grams at ``1000`` AND unigrams at ``350``
    - Class B explicit word scalar runs (ASCII ``[0-9A-Za-z_]`` + explicit non-ASCII letter ranges):
      - all ``'_'`` ignored; else emit ``(ascii_lower(raw), 1000)``, split on ``'_'`` into non-empty
        segments, split each segment on ASCII camelCase/digit boundaries, and emit ``(sub, 1000)``
        whenever ``sub != full`` (no cross-segment deduplication).
    - Class C: all other scalars are separators.
    """
    if not text:
        return []
    tokens: list[tuple[str, int]] = []
    n = len(text)
    i = 0
    while i < n:
        cp = ord(text[i])
        if is_cjk_scalar(cp):
            j = i + 1
            while j < n and is_cjk_scalar(ord(text[j])):
                j += 1
            run = text[i:j]
            m = len(run)
            if m == 1:
                tokens.append((run, 1000))
            else:
                for k in range(m - 1):
                    tokens.append((run[k : k + 2], 1000))
                for k in range(m):
                    tokens.append((run[k], 350))
            i = j
            continue

        if is_word_scalar(cp):
            j = i + 1
            while j < n and is_word_scalar(ord(text[j])):
                j += 1
            raw_tok = text[i:j]
            segs = [s for s in raw_tok.split("_") if s]
            if segs:
                full = ascii_lower(raw_tok)
                tokens.append((full, 1000))
                for seg in segs:
                    for part in _split_ascii_camel_and_digits(seg):
                        if part and part != full:
                            tokens.append((part, 1000))
            i = j
            continue

        i += 1
    return tokens


# ---------------------------------------------------------------------------
# Pure 64-Bit Integer Fixed-Point BM25F
# ---------------------------------------------------------------------------

def ln_scaled_1e4(num: int, den: int) -> int:
    """Pure integer fixed-point ``floor(ln(num / den) * 10_000)`` with 16-entry log2 table (0 float drift)."""
    if num <= den or den <= 0:
        return 0
    q = num // den
    k = q.bit_length() - 1
    mant = min(131071, max(65536, (num << 16) // (den << k)))
    frac = mant - 65536
    idx = frac >> 12
    rem = frac & 4095
    log2_frac = (
        LOG2_FRAC_1E4[idx]
        + ((LOG2_FRAC_1E4[idx + 1] - LOG2_FRAC_1E4[idx]) * rem) // 4096
    )
    log2_1e4 = k * 10000 + log2_frac
    return max(1, (log2_1e4 * 693147) // 1_000_000)


def bm25_idf_1e4(n_docs: int, df: int) -> int:
    """Pure integer BM25 IDF ``ln((2*N + 2) / (2*df + 1)) * 10_000``."""
    return ln_scaled_1e4(2 * n_docs + 2, 2 * df + 1)


# ---------------------------------------------------------------------------
# 5-Part Watermark Snapshot Cursor (rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>)
# ---------------------------------------------------------------------------

def _encode_base36(n: int) -> str:
    if n == 0:
        return "0"
    digits: list[str] = []
    cur = n
    while cur > 0:
        cur, rem = divmod(cur, 36)
        digits.append(_BASE36_ALPHABET[rem])
    digits.reverse()
    return "".join(digits)


def _decode_base36(s: str) -> int | None:
    if not s:
        return None
    if s != "0" and s[0] == "0":
        return None
    if any(ch not in _BASE36_SET for ch in s):
        return None
    val = int(s, 36)
    if val < 0 or val > MAX_SAFE_INT:
        return None
    if _encode_base36(val) != s:
        return None
    return val


def compute_watermark_tag(msg: Mapping[str, Any]) -> str:
    """Compute exact 11-char base64url lineage tag (first 8 bytes of SHA-256) for a watermark message."""
    role = str(msg.get("role") or "")
    created_at = str(msg.get("createdAt") or "")
    turn_id = str(msg.get("turnId") or "")
    content = str(msg.get("content") or "")
    payload = f"wm1\x00{role}\x00{created_at}\x00{turn_id}\x00{content}".encode("utf-8")
    digest = hashlib.sha256(payload).digest()
    return base64.urlsafe_b64encode(digest[:8]).decode("ascii").rstrip("=")


def _cursor_mac22(cid: str, wm_tag11: str, query: str, watermark: int, rank: int) -> str:
    payload = f"rc1\x00{cid}\x00{wm_tag11}\x00{query}\x00{watermark}\x00{rank}".encode("utf-8")
    digest = hashlib.sha256(payload).digest()
    return base64.urlsafe_b64encode(digest[:16]).decode("ascii").rstrip("=")


def encode_recall_cursor(cid: str, wm_tag11: str, query: str, watermark: int, rank: int) -> str:
    """Encode 5-part watermark snapshot cursor ``rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>``."""
    mac = _cursor_mac22(cid, wm_tag11, query, watermark, rank)
    return f"rc1.{mac}.{wm_tag11}.{_encode_base36(watermark)}.{_encode_base36(rank)}"


def decode_recall_cursor(cursor: str, cid: str, query: str) -> tuple[str, int, int]:
    """Verify and decode 5-part watermark cursor into ``(wm_tag11, watermark_msg_index, next_rank)``."""
    parts = cursor.split(".")
    if len(parts) != 5 or parts[0] != "rc1":
        raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
    mac_part, wm_tag11, wm_b36, rank_b36 = parts[1], parts[2], parts[3], parts[4]
    if len(mac_part) != 22 or any(ch not in _B64URL_SET for ch in mac_part):
        raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
    if len(wm_tag11) != 11 or any(ch not in _B64URL_SET for ch in wm_tag11):
        raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
    watermark = _decode_base36(wm_b36)
    rank = _decode_base36(rank_b36)
    if watermark is None or rank is None:
        raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
    expected = _cursor_mac22(cid, wm_tag11, query, watermark, rank)
    if not hmac.compare_digest(mac_part, expected):
        raise ServiceError("invalid-arguments", 400, {"field": "cursor", "reason": "invalid-cursor"})
    return wm_tag11, watermark, rank


# ---------------------------------------------------------------------------
# Unified Raw UTF-8 Coordinate Helpers (Zero Disk I/O for Search & Range)
# ---------------------------------------------------------------------------

def _lookup_call_meta(records: Mapping[str, Any], call_ref: str | None) -> dict[str, Any] | None:
    """Zero-disk-I/O lookup of ``CallMeta`` from ``SecondaryMetaIndex`` (with dict fallback)."""
    if not isinstance(call_ref, str) or not call_ref:
        return None
    journal = getattr(records, "_journal", None)
    sec = getattr(journal, "secondary_meta", None) if journal is not None else None
    if sec is not None:
        slot = sec.active_calls.get(call_ref)
        if slot is not None and isinstance(slot[1], dict):
            return slot[1]
        return None
    rec = records.get(f"call:{call_ref}")
    if not isinstance(rec, dict):
        return None
    out: dict[str, Any] = {"callRef": call_ref}
    cont = rec.get("continuation")
    if isinstance(cont, dict):
        if isinstance(cont.get("p1"), str):
            out["p1"] = cont["p1"]
        if isinstance(cont.get("digest"), str):
            out["continuationDigest"] = cont["digest"]
        if type(cont.get("bytes")) is int:
            out["continuationBytes"] = cont["bytes"]
    if rec.get("argumentsOversized") is True:
        out["argumentsOversized"] = True
        if type(rec.get("argumentsBytes")) is int:
            out["argumentsBytes"] = rec["argumentsBytes"]
    else:
        raw_args = rec.get("rawArguments")
        if isinstance(raw_args, dict) and isinstance(raw_args.get("artifactRef"), str):
            out["argsArtifactRef"] = raw_args["artifactRef"]
            if type(raw_args.get("bytes")) is int:
                out["argumentsBytes"] = raw_args["bytes"]
        elif isinstance(raw_args, str):
            out["argumentsBytes"] = len(raw_args.encode("utf-8"))
    return out


def _message_inline_text(msg: dict[str, Any]) -> str:
    content = msg.get("content")
    if isinstance(content, str) and content:
        return content
    parts = msg.get("parts")
    if isinstance(parts, list) and parts:
        segs = [
            p["text"]
            for p in parts
            if isinstance(p, dict) and p.get("type") == "text" and isinstance(p.get("text"), str) and p["text"]
        ]
        if segs:
            return "\n".join(segs)
    return ""


def _extract_tool_raw_view(
    msg: dict[str, Any],
    call_meta: dict[str, Any] | None,
) -> tuple[str, int, str | None, bool]:
    """Extract ``(raw_text, total_bytes, artifact_ref, is_partial_preview)`` without reading disk.

    For ``p1.`` truncated tool messages, unpacks ``envelope["preview"]`` so byte offsets match
    the underlying artifact byte-for-byte in the unified unescaped raw UTF-8 coordinate space.
    """
    raw_content = msg.get("content")
    text = raw_content if isinstance(raw_content, str) else _message_inline_text(msg)

    has_p1_meta = bool(
        isinstance(call_meta, dict)
        and isinstance(call_meta.get("p1"), str)
        and call_meta["p1"]
    )
    parsed_env: dict[str, Any] | None = None
    if text.startswith("{") and '"truncated":true' in text:
        try:
            cand = json.loads(text)
            if (
                isinstance(cand, dict)
                and cand.get("truncated") is True
                and isinstance(cand.get("preview"), str)
                and isinstance(cand.get("artifactRef"), str)
            ):
                parsed_env = cand
        except (ValueError, TypeError):
            parsed_env = None

    if parsed_env is not None:
        preview = parsed_env["preview"]
        art_ref = (
            call_meta["p1"]
            if has_p1_meta and isinstance(call_meta, dict)
            else str(parsed_env["artifactRef"])
        )
        cont_bytes = (
            call_meta.get("continuationBytes")
            if isinstance(call_meta, dict) and type(call_meta.get("continuationBytes")) is int
            else None
        )
        env_total = parsed_env.get("totalBytes")
        total_bytes = (
            cont_bytes
            if cont_bytes is not None
            else (env_total if type(env_total) is int and env_total >= 0 else len(preview.encode("utf-8")))
        )
        return preview, total_bytes, art_ref, True

    if has_p1_meta and isinstance(call_meta, dict):
        cont_bytes = call_meta.get("continuationBytes")
        raw_len = len(sanitize_utf8(text).encode("utf-8"))
        total_bytes = cont_bytes if type(cont_bytes) is int and cont_bytes >= raw_len else raw_len
        return text, total_bytes, str(call_meta["p1"]), total_bytes > raw_len

    clean = sanitize_utf8(text)
    return clean, len(clean.encode("utf-8")), None, False


def _parse_summarized_tool_arguments(args_str: str) -> dict[str, Any] | None:
    if not args_str.startswith("{"):
        return None
    if (
        '"_argumentsTruncated":true' not in args_str
        and '"_argumentsOversized":true' not in args_str
        and '"_invalidJsonArguments":true' not in args_str
    ):
        return None
    try:
        obj = json.loads(args_str)
    except (ValueError, TypeError):
        return None
    if isinstance(obj, dict) and (
        obj.get("_argumentsTruncated") is True
        or obj.get("_argumentsOversized") is True
        or obj.get("_invalidJsonArguments") is True
    ):
        return obj
    return None


def _collapse_ws_snippet(s: str) -> str:
    out: list[str] = []
    in_ws = False
    for ch in s:
        if ch in (" ", "\t", "\n", "\v", "\f", "\r"):
            if out and not in_ws:
                out.append(" ")
                in_ws = True
        else:
            out.append(ch)
            in_ws = False
    if out and out[-1] == " ":
        out.pop()
    return "".join(out)


def _extract_snippet_around(text: str, hit_offset: int, max_bytes: int = 200) -> str:
    clean = sanitize_utf8(text)
    raw = clean.encode("utf-8")
    total = len(raw)
    if total == 0 or max_bytes <= 0:
        return ""
    if total <= max_bytes:
        return _collapse_ws_snippet(clean)
    lead = max_bytes // 3
    win_start = align_utf8_start(raw, max(0, hit_offset - lead))
    win_end = align_utf8_end(raw, win_start, min(total, win_start + max_bytes))
    if win_end <= win_start:
        win_end = utf8_char_end(raw, win_start)
    body = _collapse_ws_snippet(raw[win_start:win_end].decode("utf-8", errors="replace"))
    prefix = "..." if win_start > 0 else ""
    suffix = "..." if win_end < total else ""
    return f"{prefix}{body}{suffix}"


def _find_first_hit_offset(raw_text: str, search_needles: list[str]) -> int | None:
    """Find earliest 0-based UTF-8 byte offset matching any needle (ASCII-lowercased)."""
    if not raw_text or not search_needles:
        return None
    clean = sanitize_utf8(raw_text)
    lowered = ascii_lower(clean)
    best_char_pos: int | None = None
    for needle in search_needles:
        if not needle:
            continue
        pos = lowered.find(needle)
        if pos >= 0 and (best_char_pos is None or pos < best_char_pos):
            best_char_pos = pos
    if best_char_pos is None:
        return None
    return len(clean[:best_char_pos].encode("utf-8"))


# ---------------------------------------------------------------------------
# Search Mode
# ---------------------------------------------------------------------------

def _extract_unit_tokens_and_sources(
    unit: dict[str, Any],
    records: Mapping[str, Any],
) -> tuple[dict[str, dict[str, int]], dict[str, int], set[str], list[dict[str, Any]], bool]:
    """Apply message/toolCall-level anti-echo and build exact 4-field BM25F term-frequency maps + hit sources."""
    field_tf: dict[str, dict[str, int]] = {f: {} for f in FIELD_ORDER}
    field_dl: dict[str, int] = {f: 0 for f in FIELD_ORDER}
    doc_terms: set[str] = set()
    sources: list[dict[str, Any]] = []
    skipped_refs: set[str] = set()
    skipped_ids: set[str] = set()
    has_assistant_in_unit = False
    has_non_echo = False

    def _ingest_tokens(field: str, text: str) -> None:
        if not text:
            return
        tf_map = field_tf[field]
        dl_add = 0
        for term, weight in tokenize_text(text):
            tf_map[term] = tf_map.get(term, 0) + weight
            dl_add += weight
            doc_terms.add(term)
        field_dl[field] += dl_add

    def _ingest_literal_id(field: str, literal: str) -> None:
        clean = literal.strip()
        if not clean:
            return
        term = ascii_lower(clean)
        tf_map = field_tf[field]
        tf_map[term] = tf_map.get(term, 0) + 1000
        field_dl[field] += 1000
        doc_terms.add(term)

    for m in unit["messages"]:
        role = m.get("role")
        idx = int(m["index"])

        if role == "user":
            txt = _message_inline_text(m)
            if txt:
                has_non_echo = True
                _ingest_tokens("user", txt)
                sources.append({
                    "field": "user",
                    "messageIndex": idx,
                    "role": "user",
                    "text": txt,
                })
            continue

        if role == "event":
            ev_name = str(m.get("event") or "")
            txt = _message_inline_text(m)
            if ev_name:
                has_non_echo = True
                _ingest_tokens("sig", ev_name)
            if txt:
                has_non_echo = True
                _ingest_tokens("assistant", txt)
            if ev_name or txt:
                sources.append({
                    "field": "assistant" if txt else "sig",
                    "messageIndex": idx,
                    "role": "event",
                    "name": ev_name,
                    "sigText": ev_name,
                    "text": txt,
                })
            continue

        if role == "assistant":
            has_assistant_in_unit = True
            raw_tcs = m.get("toolCalls") or ()
            kept_tcs: list[dict[str, Any]] = []
            for tc in raw_tcs:
                if not isinstance(tc, dict):
                    continue
                tname = str(tc.get("name") or "")
                if tname in ECHO_TOOL_NAMES:
                    cref = tc.get("callRef")
                    cid = tc.get("id")
                    if isinstance(cref, str) and cref:
                        skipped_refs.add(cref)
                    if isinstance(cid, str) and cid:
                        skipped_ids.add(cid)
                    continue
                kept_tcs.append(tc)

            # Always preserve non-empty assistant prose even when all toolCalls are echo tools!
            asst_text = _message_inline_text(m)
            if asst_text:
                has_non_echo = True
                _ingest_tokens("assistant", asst_text)
                sources.append({
                    "field": "assistant",
                    "messageIndex": idx,
                    "role": "assistant",
                    "text": asst_text,
                })

            for tc in kept_tcs:
                has_non_echo = True
                tname = str(tc.get("name") or "")
                tc_id = str(tc.get("id") or "")
                tc_ref = str(tc.get("callRef") or "")
                if tname:
                    _ingest_tokens("sig", tname)
                if tc_id:
                    _ingest_literal_id("sig", tc_id)
                if tc_ref:
                    _ingest_literal_id("sig", tc_ref)
                raw_args = tc.get("arguments")
                args_str = raw_args if isinstance(raw_args, str) else ""
                if args_str:
                    _ingest_tokens("tool", args_str)
                sig_parts = [p for p in (tname, tc_id, tc_ref) if p]
                sources.append({
                    "field": "sig",
                    "messageIndex": idx,
                    "role": "assistant",
                    "name": tname,
                    "callId": tc_id,
                    "sigText": " ".join(sig_parts),
                    "text": args_str,
                })
            continue

        if role == "tool":
            tname = str(m.get("name") or "")
            cref = m.get("callRef")
            cid = m.get("callId")
            if (
                tname in ECHO_TOOL_NAMES
                or (isinstance(cref, str) and cref in skipped_refs)
                or (isinstance(cid, str) and cid in skipped_ids)
            ):
                continue
            has_non_echo = True
            call_meta = _lookup_call_meta(records, cref if isinstance(cref, str) else None)
            raw_text, _total_bytes, _art_ref, _partial = _extract_tool_raw_view(m, call_meta)
            # Only fallback-ingest sig metadata for orphan tool messages (avoid doubling paired assistant sig!)
            if not has_assistant_in_unit:
                if tname:
                    _ingest_tokens("sig", tname)
                if isinstance(cid, str) and cid:
                    _ingest_literal_id("sig", cid)
                if isinstance(cref, str) and cref:
                    _ingest_literal_id("sig", cref)
            if raw_text:
                _ingest_tokens("tool", raw_text)
            sig_parts = [p for p in (tname, str(cid or ""), str(cref or "")) if p]
            sources.append({
                "field": "tool",
                "messageIndex": idx,
                "role": "tool",
                "name": tname,
                "callId": str(cid or ""),
                "sigText": " ".join(sig_parts),
                "text": raw_text,
            })

    if not has_non_echo:
        return field_tf, field_dl, doc_terms, sources, False

    # Index exact literal unitId (e.g. "u_3") into "sig" without splitting!
    _ingest_literal_id("sig", str(unit["unitId"]))
    return field_tf, field_dl, doc_terms, sources, True


def _pack_search_result(
    *,
    conversation_id: str,
    wm_tag11: str,
    query: str,
    status: str,
    total_matched: int,
    ranked_hits: list[dict[str, Any]],
    watermark: int,
    start_rank: int,
    limit: int,
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    page_candidates = ranked_hits[start_rank : start_rank + limit]

    def _encode_with(hits_list: list[dict[str, Any]]) -> tuple[dict[str, Any], str, int]:
        next_rank = start_rank + len(hits_list)
        has_more = next_rank < total_matched
        res: dict[str, Any] = {
            "mode": "search",
            "status": status,
            "query": query,
            "totalMatched": total_matched,
            "hits": hits_list,
            "hasMore": has_more,
        }
        if has_more:
            res["nextCursor"] = encode_recall_cursor(
                conversation_id, wm_tag11, query, watermark, next_rank
            )
        enc = json.dumps(res, ensure_ascii=False, separators=(",", ":"))
        return res, enc, serialized_inner_json_bytes(enc)

    if not page_candidates:
        res, enc, nbytes = _encode_with([])
        if nbytes > effective_budget:
            raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
        return res, enc

    packed: list[dict[str, Any]] = []
    last_res: dict[str, Any] | None = None
    last_enc: str | None = None
    for cand in page_candidates:
        trial = [*packed, cand]
        res, enc, nbytes = _encode_with(trial)
        if nbytes <= effective_budget:
            packed = trial
            last_res, last_enc = res, enc
        else:
            break

    if packed and last_res is not None and last_enc is not None:
        return last_res, last_enc

    # Single first hit exceeded budget -> shrink snippet & matchedMessages so we ALWAYS advance >= 1 hit!
    first = dict(page_candidates[0])
    for snip_cap, mm_cap in ((120, 2), (64, 1), (0, 1), (0, 0)):
        trimmed = dict(first)
        if snip_cap == 0:
            trimmed["snippet"] = ""
        else:
            trimmed["snippet"] = utf8_codepoint_prefix(str(first.get("snippet", "")), snip_cap)
        trimmed["matchedMessages"] = list(first.get("matchedMessages") or ())[:mm_cap]
        res, enc, nbytes = _encode_with([trimmed])
        if nbytes <= effective_budget:
            return res, enc

    # Extreme fallback: minimal metadata hit (strictly advances >= 1, MUST fit effective_budget!)
    minimal_hit = {
        "unitId": first["unitId"],
        "summaryId": first["summaryId"],
        "kind": first["kind"],
        "startMsgIndex": first["startMsgIndex"],
        "endMsgIndex": first["endMsgIndex"],
        "score": first["score"],
        "matchedFields": first["matchedFields"],
        "snippet": "",
        "matchedMessages": [],
        "neighbors": first["neighbors"],
    }
    res, enc, nbytes = _encode_with([minimal_hit])
    if nbytes > effective_budget:
        raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
    return res, enc


def run_recall_search(
    *,
    conversation_id: str,
    query: str,
    cursor: str | None,
    limit: int,
    raw_messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None,
    records: Mapping[str, Any],
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    """Execute Search mode with anti-echo, 64-bit integer BM25F, and 5-part lineage watermark cursor."""
    all_leaf_units, _ = build_all_leaf_units(raw_messages, compaction_view)
    compacted_leaves = [u for u in all_leaf_units if u["compacted"]]
    current_compacted_max = (
        max(u["endMsgIndex"] for u in compacted_leaves) if compacted_leaves else -1
    )
    msg_by_index: dict[int, dict[str, Any]] = {
        int(m["index"]): m for m in raw_messages if isinstance(m, dict) and "index" in m
    }

    if cursor is not None:
        # Phase 1: format + canonical base36 + 128-bit MAC verification
        cursor_wm_tag11, watermark, start_rank = decode_recall_cursor(cursor, conversation_id, query)
        # Phase 2: lineage check against current branch active CompactionView compact spans + wmTag11
        watermark_in_compact = (
            isinstance(compaction_view, dict)
            and any(u["startMsgIndex"] <= watermark <= u["endMsgIndex"] for u in compacted_leaves)
        )
        wm_msg = msg_by_index.get(watermark)
        if (
            not watermark_in_compact
            or not isinstance(wm_msg, dict)
            or not hmac.compare_digest(compute_watermark_tag(wm_msg), cursor_wm_tag11)
        ):
            raise ServiceError(
                "invalid-arguments",
                400,
                {"field": "cursor", "reason": "stale-cursor"},
            )
        wm_tag11 = cursor_wm_tag11
    else:
        watermark = current_compacted_max
        start_rank = 0
        wm_msg = msg_by_index.get(watermark) if watermark >= 0 else None
        wm_tag11 = compute_watermark_tag(wm_msg) if isinstance(wm_msg, dict) else ""

    if not compacted_leaves:
        return _pack_search_result(
            conversation_id=conversation_id,
            wm_tag11=wm_tag11,
            query=query,
            status="no_compacted_history",
            total_matched=0,
            ranked_hits=[],
            watermark=max(0, watermark),
            start_rank=0,
            limit=limit,
            effective_budget=effective_budget,
        )

    # Freeze search corpus at watermark (immune to concurrent background compaction appending c_2!)
    window_leaves = [u for u in compacted_leaves if u["endMsgIndex"] <= watermark]

    # Neighbor lookup across full leaf timeline
    neighbor_map: dict[str, dict[str, str]] = {}
    for pos, leaf in enumerate(all_leaf_units):
        nb: dict[str, str] = {}
        if pos > 0:
            nb["prev"] = all_leaf_units[pos - 1]["unitId"]
        if pos + 1 < len(all_leaf_units):
            nb["next"] = all_leaf_units[pos + 1]["unitId"]
        neighbor_map[leaf["unitId"]] = nb

    # Extract per-unit 4 fields with anti-echo and tokenize
    docs: list[dict[str, Any]] = []
    df_counts: dict[str, int] = {}
    total_dl: dict[str, int] = {f: 0 for f in FIELD_ORDER}

    for u in window_leaves:
        field_tf, field_dl, doc_terms, sources, has_non_echo = _extract_unit_tokens_and_sources(
            u, records
        )
        if not has_non_echo or not doc_terms:
            continue
        for f in FIELD_ORDER:
            total_dl[f] += field_dl[f]
        for term in doc_terms:
            df_counts[term] = df_counts.get(term, 0) + 1
        docs.append({
            "unit": u,
            "field_tf": field_tf,
            "field_dl": field_dl,
            "sources": sources,
        })

    n_docs = len(docs)
    if n_docs == 0:
        if cursor is not None and start_rank > 0:
            raise ServiceError(
                "invalid-arguments",
                400,
                {"field": "cursor", "reason": "invalid-cursor"},
            )
        return _pack_search_result(
            conversation_id=conversation_id,
            wm_tag11=wm_tag11,
            query=query,
            status="no_matches",
            total_matched=0,
            ranked_hits=[],
            watermark=max(0, watermark),
            start_rank=start_rank,
            limit=limit,
            effective_budget=effective_budget,
        )

    is_wildcard = query == "*"
    scored: list[tuple[int, int, str, dict[str, Any], list[str]]] = []

    if is_wildcard:
        for doc in docs:
            u = doc["unit"]
            non_empty_fields = [f for f in FIELD_ORDER if doc["field_dl"][f] > 0]
            scored.append((0, int(u["endMsgIndex"]), str(u["unitId"]), doc, non_empty_fields))
        scored.sort(key=lambda item: (-item[1], item[2]))
        needles: list[str] = []
    else:
        q_raw_tokens = tokenize_text(query)
        q_terms: dict[str, int] = {}
        for term, w in q_raw_tokens:
            prev_w = q_terms.get(term, 0)
            if w > prev_w:
                q_terms[term] = w
        if not q_terms:
            if cursor is not None and start_rank > 0:
                raise ServiceError(
                    "invalid-arguments",
                    400,
                    {"field": "cursor", "reason": "invalid-cursor"},
                )
            return _pack_search_result(
                conversation_id=conversation_id,
                wm_tag11=wm_tag11,
                query=query,
                status="no_matches",
                total_matched=0,
                ranked_hits=[],
                watermark=max(0, watermark),
                start_rank=start_rank,
                limit=limit,
                effective_budget=effective_budget,
            )

        avgdl: dict[str, int] = {
            f: max(1, total_dl[f] // n_docs) for f in FIELD_ORDER
        }
        idf_map: dict[str, int] = {
            t: bm25_idf_1e4(n_docs, df_counts[t])
            for t in q_terms
            if t in df_counts
        }

        for pos, doc in enumerate(docs):
            u = doc["unit"]
            raw_score = 0
            matched_field_set: set[str] = set()
            for term, q_weight in q_terms.items():
                idf = idf_map.get(term)
                if idf is None:
                    continue
                pseudo_tf_m = 0
                for f in FIELD_ORDER:
                    tf_m = doc["field_tf"][f].get(term, 0)
                    if tf_m <= 0:
                        continue
                    matched_field_set.add(f)
                    dl_f = doc["field_dl"][f]
                    norm_f_m = (1000 - B_M) + (B_M * dl_f) // avgdl[f]
                    # w_f is scaled by 10 (30, 22, 18, 10) -> * 100 / norm_f_m keeps milli-scale
                    pseudo_tf_m += (FIELD_WEIGHTS[f] * tf_m * 100) // norm_f_m
                if pseudo_tf_m > 0:
                    tf_sat_m = (pseudo_tf_m * (1000 + K1_M)) // (pseudo_tf_m + K1_M)
                    raw_score += max(1, (idf * tf_sat_m * q_weight) // 1_000_000)

            if raw_score > 0:
                recency = 1000 + (150 * pos) // max(1, n_docs - 1)
                final_score = max(1, (raw_score * recency) // 1000)
                matched_fields = [f for f in FIELD_ORDER if f in matched_field_set]
                scored.append((final_score, int(u["endMsgIndex"]), str(u["unitId"]), doc, matched_fields))

        scored.sort(key=lambda item: (-item[0], -item[1], item[2]))
        # Prefer full lowercased query, then longest/highest-weight query terms for hitOffset & snippet
        needles = [ascii_lower(query)]
        for term, _w in sorted(q_terms.items(), key=lambda kv: (-kv[1], -len(kv[0]), kv[0])):
            if term not in needles:
                needles.append(term)

    if cursor is not None and start_rank > len(scored):
        raise ServiceError(
            "invalid-arguments",
            400,
            {"field": "cursor", "reason": "invalid-cursor"},
        )

    ranked_hits: list[dict[str, Any]] = []
    for score, _end_idx, uid, doc, matched_fields in scored:
        u = doc["unit"]
        sources = doc["sources"]
        matched_messages: list[dict[str, Any]] = []
        best_snippet_text = ""
        best_snippet_offset = 0
        best_snippet_prio = -1
        prio_of = {"user": 4, "sig": 3, "assistant": 2, "tool": 1}

        for src in sources:
            src_text = src.get("text") or ""
            src_sig = src.get("sigText") or ""
            if is_wildcard:
                hit_off: int | None = 0
            else:
                hit_off = _find_first_hit_offset(src_text, needles)
                if hit_off is None and src_sig and _find_first_hit_offset(src_sig, needles) is not None:
                    hit_off = 0
            if hit_off is None:
                continue

            mm_entry: dict[str, Any] = {
                "messageIndex": src["messageIndex"],
                "role": src["role"],
                "hitOffset": hit_off,
            }
            if src.get("name"):
                mm_entry["name"] = src["name"]
            if src.get("callId"):
                mm_entry["callId"] = src["callId"]
            if len(matched_messages) < 4:
                matched_messages.append(mm_entry)

            p = prio_of.get(src.get("field", "tool"), 1)
            cand_text = src_text if src_text else src_sig
            if cand_text and p > best_snippet_prio:
                best_snippet_prio = p
                best_snippet_text = cand_text
                best_snippet_offset = hit_off

        if not matched_messages and sources:
            s0 = sources[0]
            mm0: dict[str, Any] = {
                "messageIndex": s0["messageIndex"],
                "role": s0["role"],
                "hitOffset": 0,
            }
            if s0.get("name"):
                mm0["name"] = s0["name"]
            if s0.get("callId"):
                mm0["callId"] = s0["callId"]
            matched_messages.append(mm0)
            best_snippet_text = s0.get("text") or s0.get("sigText") or ""
            best_snippet_offset = 0

        snippet = _extract_snippet_around(best_snippet_text, best_snippet_offset, 200)
        hit_obj: dict[str, Any] = {
            "unitId": uid,
            "summaryId": u["summaryId"],
            "kind": u["kind"],
            "startMsgIndex": u["startMsgIndex"],
            "endMsgIndex": u["endMsgIndex"],
            "score": score,
            "matchedFields": matched_fields,
            "snippet": snippet,
            "matchedMessages": matched_messages,
            "neighbors": neighbor_map.get(uid, {}),
        }
        ranked_hits.append(hit_obj)

    status = "ok" if ranked_hits else "no_matches"
    return _pack_search_result(
        conversation_id=conversation_id,
        wm_tag11=wm_tag11,
        query=query,
        status=status,
        total_matched=len(ranked_hits),
        ranked_hits=ranked_hits,
        watermark=max(0, watermark),
        start_rank=start_rank,
        limit=limit,
        effective_budget=effective_budget,
    )


# ---------------------------------------------------------------------------
# Range Mode (with Active Stubs, Compact Folding, and 4-Rung Escalation Ladder)
# ---------------------------------------------------------------------------

def _fold_utf8_text(
    text: str,
    *,
    total_bytes: int,
    threshold: int | None,
    head_budget: int,
    tail_budget: int,
    is_partial_preview: bool = False,
) -> tuple[str, bool, int | None]:
    """UTF-8 codepoint-safe head/tail folder returning ``(display_text, truncated, resume_offset)``."""
    clean = sanitize_utf8(text)
    raw = clean.encode("utf-8")
    raw_len = len(raw)

    if threshold is None:
        if is_partial_preview and total_bytes > raw_len:
            omitted = total_bytes - raw_len
            return (
                f"{clean}\n... [{omitted} bytes remaining; resume at offset {raw_len}] ...",
                True,
                raw_len,
            )
        return clean, False, None

    if threshold == 0 and head_budget == 0 and tail_budget == 0:
        if total_bytes == 0 and raw_len == 0:
            return "", False, None
        return "", True, 0

    if is_partial_preview:
        if raw_len > threshold:
            head_end = align_utf8_end(raw, 0, head_budget)
            head_str = raw[:head_end].decode("utf-8")
            omitted = max(0, total_bytes - head_end)
            return (
                f"{head_str}\n... [{omitted} bytes omitted; resume at offset {head_end}] ...",
                True,
                head_end,
            )
        if total_bytes > raw_len:
            omitted = total_bytes - raw_len
            return (
                f"{clean}\n... [{omitted} bytes remaining; resume at offset {raw_len}] ...",
                True,
                raw_len,
            )
        return clean, False, None

    if raw_len <= threshold:
        return clean, False, None

    head_end = align_utf8_end(raw, 0, head_budget)
    tail_start = align_utf8_start(raw, max(head_end, raw_len - tail_budget))
    if tail_start <= head_end:
        return clean, False, None
    head_str = raw[:head_end].decode("utf-8")
    tail_str = raw[tail_start:].decode("utf-8")
    omitted = tail_start - head_end
    return (
        f"{head_str}\n... [{omitted} bytes omitted; resume at offset {head_end}] ...\n{tail_str}",
        True,
        head_end,
    )


def _render_range_message(
    msg: dict[str, Any],
    records: Mapping[str, Any],
    *,
    tool_threshold: int | None,
    tool_head: int,
    tool_tail: int,
    prose_threshold: int | None,
    prose_head: int,
    prose_tail: int,
) -> dict[str, Any]:
    role = msg.get("role", "")
    idx = int(msg["index"])

    if role == "tool":
        cref = msg.get("callRef")
        call_meta = _lookup_call_meta(records, cref if isinstance(cref, str) else None)
        raw_text, total_bytes, art_ref, is_partial = _extract_tool_raw_view(msg, call_meta)
        display, truncated, resume_offset = _fold_utf8_text(
            raw_text,
            total_bytes=total_bytes,
            threshold=tool_threshold,
            head_budget=tool_head,
            tail_budget=tool_tail,
            is_partial_preview=is_partial,
        )
        item: dict[str, Any] = {
            "index": idx,
            "role": "tool",
            "content": display,
            "isError": bool(msg.get("isError", False)),
        }
        if isinstance(msg.get("name"), str) and msg["name"]:
            item["name"] = msg["name"]
        if isinstance(msg.get("callId"), str) and msg["callId"]:
            item["callId"] = msg["callId"]
        if isinstance(cref, str) and cref:
            item["callRef"] = cref
        if art_ref is not None:
            item["artifactRef"] = art_ref
        if truncated or is_partial:
            item["truncated"] = True
            item["totalBytes"] = total_bytes
            if resume_offset is not None:
                item["resumeOffset"] = resume_offset
        return item

    if role == "assistant":
        raw_text = _message_inline_text(msg)
        total_bytes = len(sanitize_utf8(raw_text).encode("utf-8"))
        display, truncated, resume_offset = _fold_utf8_text(
            raw_text,
            total_bytes=total_bytes,
            threshold=prose_threshold,
            head_budget=prose_head,
            tail_budget=prose_tail,
            is_partial_preview=False,
        )
        item = {
            "index": idx,
            "role": "assistant",
            "content": display,
        }
        if truncated:
            item["truncated"] = True
            item["totalBytes"] = total_bytes
            if resume_offset is not None:
                item["resumeOffset"] = resume_offset

        raw_tcs = msg.get("toolCalls")
        if isinstance(raw_tcs, list) and raw_tcs:
            tcs_out: list[dict[str, Any]] = []
            for tc in raw_tcs:
                if not isinstance(tc, dict):
                    continue
                tc_ref = tc.get("callRef")
                call_meta = _lookup_call_meta(records, tc_ref if isinstance(tc_ref, str) else None)
                tc_args = tc.get("arguments")
                args_str = tc_args if isinstance(tc_args, str) else ""
                tc_out: dict[str, Any] = {
                    "id": str(tc.get("id") or ""),
                    "name": str(tc.get("name") or ""),
                }
                if isinstance(tc_ref, str) and tc_ref:
                    tc_out["callRef"] = tc_ref

                is_oversized = bool(
                    isinstance(call_meta, dict) and call_meta.get("argumentsOversized") is True
                )
                arg_art_ref = (
                    call_meta.get("argsArtifactRef")
                    if isinstance(call_meta, dict) and isinstance(call_meta.get("argsArtifactRef"), str)
                    else None
                )
                meta_arg_bytes = (
                    call_meta.get("argumentsBytes")
                    if isinstance(call_meta, dict) and type(call_meta.get("argumentsBytes")) is int
                    else None
                )

                summary_obj = _parse_summarized_tool_arguments(args_str)
                if is_oversized:
                    tc_out["arguments"] = ""
                    tc_out["argumentsOversized"] = True
                    sum_total = summary_obj.get("_totalBytes") if isinstance(summary_obj, dict) else None
                    tc_out["argumentsBytes"] = (
                        meta_arg_bytes
                        if meta_arg_bytes is not None
                        else (sum_total if type(sum_total) is int and sum_total >= 0 else 0)
                    )
                    tc_out["truncated"] = True
                elif summary_obj is not None:
                    tc_out["arguments"] = "" if (tool_threshold == 0 and tool_head == 0) else args_str
                    sum_total = summary_obj.get("_totalBytes")
                    tc_out["argumentsBytes"] = (
                        sum_total
                        if type(sum_total) is int and sum_total >= 0
                        else (
                            meta_arg_bytes
                            if meta_arg_bytes is not None
                            else len(sanitize_utf8(args_str).encode("utf-8"))
                        )
                    )
                    if arg_art_ref is not None:
                        tc_out["argumentsArtifactRef"] = arg_art_ref
                    tc_out["truncated"] = True
                    tc_out["resumeOffset"] = 0
                else:
                    raw_arg_bytes = len(sanitize_utf8(args_str).encode("utf-8"))
                    arg_disp, arg_trunc, arg_resume = _fold_utf8_text(
                        args_str,
                        total_bytes=raw_arg_bytes,
                        threshold=tool_threshold,
                        head_budget=tool_head,
                        tail_budget=tool_tail,
                        is_partial_preview=False,
                    )
                    tc_out["arguments"] = arg_disp
                    tc_out["argumentsBytes"] = raw_arg_bytes
                    if arg_art_ref is not None:
                        tc_out["argumentsArtifactRef"] = arg_art_ref
                    if arg_trunc:
                        tc_out["truncated"] = True
                        if arg_resume is not None:
                            tc_out["resumeOffset"] = arg_resume
                tcs_out.append(tc_out)
            item["toolCalls"] = tcs_out
        return item

    # user / event / other
    raw_text = _message_inline_text(msg)
    total_bytes = len(sanitize_utf8(raw_text).encode("utf-8"))
    display, truncated, resume_offset = _fold_utf8_text(
        raw_text,
        total_bytes=total_bytes,
        threshold=prose_threshold,
        head_budget=prose_head,
        tail_budget=prose_tail,
        is_partial_preview=False,
    )
    item = {
        "index": idx,
        "role": role,
        "content": display,
    }
    if role == "event" and isinstance(msg.get("event"), str):
        item["event"] = msg["event"]
    if truncated:
        item["truncated"] = True
        item["totalBytes"] = total_bytes
        if resume_offset is not None:
            item["resumeOffset"] = resume_offset
    return item


def _render_leaf_unit_for_range(
    leaf: dict[str, Any],
    records: Mapping[str, Any],
    *,
    rung: int,
    detail: str,
) -> dict[str, Any]:
    """Render one leaf unit at ``rung`` (0 = requested detail, 1 = 512B, 2 = 128B, 3 = 0B skeleton)."""
    if not leaf["compacted"]:
        return {
            "unitId": leaf["unitId"],
            "kind": leaf["kind"],
            "status": "in_active_context",
            "startMsgIndex": leaf["startMsgIndex"],
            "endMsgIndex": leaf["endMsgIndex"],
        }

    if rung == 0:
        if detail == "full":
            t_th, t_h, t_t = None, 0, 0
            p_th, p_h, p_t = None, 0, 0
        else:
            t_th, t_h, t_t = COMPACT_TOOL_FOLD_THRESHOLD, COMPACT_TOOL_HEAD_BYTES, COMPACT_TOOL_TAIL_BYTES
            p_th, p_h, p_t = COMPACT_PROSE_FOLD_THRESHOLD, COMPACT_PROSE_HEAD_BYTES, COMPACT_PROSE_TAIL_BYTES
    elif rung == 1:
        t_th, t_h, t_t = 512, 384, 128
        p_th, p_h, p_t = 512, 384, 128
    elif rung == 2:
        t_th, t_h, t_t = 128, 96, 32
        p_th, p_h, p_t = 128, 96, 32
    else:
        t_th, t_h, t_t = 0, 0, 0
        p_th, p_h, p_t = 0, 0, 0

    rendered_msgs = [
        _render_range_message(
            m,
            records,
            tool_threshold=t_th,
            tool_head=t_h,
            tool_tail=t_t,
            prose_threshold=p_th,
            prose_head=p_h,
            prose_tail=p_t,
        )
        for m in leaf["messages"]
    ]
    return {
        "unitId": leaf["unitId"],
        "summaryId": leaf["summaryId"],
        "kind": leaf["kind"],
        "status": "compacted",
        "startMsgIndex": leaf["startMsgIndex"],
        "endMsgIndex": leaf["endMsgIndex"],
        "messages": rendered_msgs,
    }


def _apply_rung4_unit_window(
    leaf: dict[str, Any],
    skeleton_unit: dict[str, Any],
    build_envelope: Any,
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    """Rung 4 ultra-wide single-step safety valve: slice unit messages/toolCalls to strictly fit ``effective_budget``."""
    skel_msgs = list(skeleton_unit.get("messages") or ())
    if not skel_msgs:
        obj, enc, nbytes = build_envelope([skeleton_unit], 1)
        if nbytes > effective_budget:
            raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
        return obj, enc

    base_unit = {k: v for k, v in skeleton_unit.items() if k != "messages"}

    def _make_partial(kept_msgs: list[dict[str, Any]], omitted_tcs: int = 0) -> dict[str, Any]:
        u = dict(base_unit)
        u["unitPartial"] = True
        u["messages"] = kept_msgs
        if len(kept_msgs) < len(skel_msgs):
            first_omitted_idx = int(skel_msgs[len(kept_msgs)]["index"])
            last_omitted_idx = int(skel_msgs[-1]["index"])
            u["omittedMessageRange"] = {
                "startMsgIndex": first_omitted_idx,
                "endMsgIndex": last_omitted_idx,
            }
        elif omitted_tcs > 0:
            u["omittedMessageRange"] = {
                "startMsgIndex": int(skel_msgs[0]["index"]),
                "endMsgIndex": int(skel_msgs[-1]["index"]),
            }
        return u

    # First try keeping prefix of messages (1 .. len(skel_msgs) - 1) via binary search
    lo = 1
    hi = len(skel_msgs) - 1
    best_count = 0
    best_pair: tuple[dict[str, Any], str] | None = None
    while lo <= hi:
        mid = (lo + hi) // 2
        cand_unit = _make_partial(skel_msgs[:mid])
        obj, enc, nbytes = build_envelope([cand_unit], 1)
        if nbytes <= effective_budget:
            best_count = mid
            best_pair = (obj, enc)
            lo = mid + 1
        else:
            hi = mid - 1

    if best_pair is not None and best_count >= 1:
        return best_pair

    # Even the single assistant message (skel_msgs[0]) exceeded budget because of too many toolCalls!
    first_msg = dict(skel_msgs[0])
    raw_tcs = list(first_msg.get("toolCalls") or ())
    if raw_tcs:
        lo_tc = 0
        hi_tc = len(raw_tcs) - 1
        best_tc_pair: tuple[dict[str, Any], str] | None = None
        while lo_tc <= hi_tc:
            mid_tc = (lo_tc + hi_tc) // 2
            m_cand = dict(first_msg)
            m_cand["toolCalls"] = raw_tcs[:mid_tc]
            omitted_tcs = len(raw_tcs) - mid_tc
            if omitted_tcs > 0:
                m_cand["omittedToolCallsCount"] = omitted_tcs
            cand_unit = _make_partial([m_cand], omitted_tcs=omitted_tcs)
            obj, enc, nbytes = build_envelope([cand_unit], 1)
            if nbytes <= effective_budget:
                best_tc_pair = (obj, enc)
                lo_tc = mid_tc + 1
            else:
                hi_tc = mid_tc - 1
        if best_tc_pair is not None:
            return best_tc_pair

    # Final floor: emit 0-message partial marker pointing to the full omittedMessageRange
    empty_partial = dict(base_unit)
    empty_partial["unitPartial"] = True
    empty_partial["messages"] = []
    empty_partial["omittedMessageRange"] = {
        "startMsgIndex": int(leaf["startMsgIndex"]),
        "endMsgIndex": int(leaf["endMsgIndex"]),
    }
    obj, enc, nbytes = build_envelope([empty_partial], 1)
    if nbytes > effective_budget:
        raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
    return obj, enc


def run_recall_range(
    *,
    start_unit_id: str,
    end_unit_id: str,
    detail: str,
    limit: int,
    raw_messages: list[dict[str, Any]],
    compaction_view: dict[str, Any] | None,
    records: Mapping[str, Any],
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    """Execute Range mode across ``u_<N>``, ``c_<N>``, and multi-gen ``summaryRanges`` with 4-rung safety valve."""
    all_leaf_units, id_to_range = build_all_leaf_units(raw_messages, compaction_view)
    start_range = id_to_range.get(start_unit_id)
    end_range = id_to_range.get(end_unit_id)
    if start_range is None or end_range is None:
        raise ServiceError(
            "recall-not-found",
            404,
            {"startUnitId": start_unit_id, "endUnitId": end_unit_id},
        )
    if end_range[1] < start_range[0]:
        raise ServiceError(
            "invalid-arguments",
            400,
            {
                "reason": "inverted-unit-range",
                "startUnitId": start_unit_id,
                "endUnitId": end_unit_id,
            },
        )

    phys_start = start_range[0]
    phys_end = end_range[1]
    selected = [
        u
        for u in all_leaf_units
        if u["startMsgIndex"] >= phys_start and u["endMsgIndex"] <= phys_end
    ]
    if not selected:
        raise ServiceError(
            "recall-not-found",
            404,
            {"startUnitId": start_unit_id, "endUnitId": end_unit_id},
        )

    max_units = min(limit, MAX_RANGE_LIMIT)

    def _build_envelope(
        rendered_units: list[dict[str, Any]],
        returned_count: int,
    ) -> tuple[dict[str, Any], str, int]:
        has_more = returned_count < len(selected)
        res: dict[str, Any] = {
            "mode": "range",
            "detail": detail,
            "units": rendered_units,
            "hasMore": has_more,
            "remainingUnits": len(selected) - returned_count,
        }
        if has_more:
            res["nextStartUnitId"] = selected[returned_count]["unitId"]
        enc = json.dumps(res, ensure_ascii=False, separators=(",", ":"))
        return res, enc, serialized_inner_json_bytes(enc)

    # First unit: try requested detail (rung 0), then escalate Rung 1 -> 2 -> 3 -> 4 if needed
    u0_r0 = _render_leaf_unit_for_range(selected[0], records, rung=0, detail=detail)
    obj0, enc0, nbytes0 = _build_envelope([u0_r0], 1)
    if nbytes0 <= effective_budget:
        packed = [u0_r0]
        last_obj, last_enc = obj0, enc0
        for idx in range(1, min(len(selected), max_units)):
            cand_u = _render_leaf_unit_for_range(selected[idx], records, rung=0, detail=detail)
            trial = [*packed, cand_u]
            obj_t, enc_t, nbytes_t = _build_envelope(trial, len(trial))
            if nbytes_t <= effective_budget:
                packed = trial
                last_obj, last_enc = obj_t, enc_t
            else:
                break
        return last_obj, last_enc

    # Escalate unit 0 through Rung 1 (512B), Rung 2 (128B), Rung 3 (0B skeleton)
    u0_skel: dict[str, Any] = u0_r0
    for rung in (1, 2, 3):
        u0_rung = _render_leaf_unit_for_range(selected[0], records, rung=rung, detail=detail)
        obj_r, enc_r, nbytes_r = _build_envelope([u0_rung], 1)
        if nbytes_r <= effective_budget:
            return obj_r, enc_r
        u0_skel = u0_rung

    # Rung 4: ultra-wide single-step window safety valve
    return _apply_rung4_unit_window(selected[0], u0_skel, _build_envelope, effective_budget)


# ---------------------------------------------------------------------------
# MessageSlice Mode (Unified Raw UTF-8 Coordinate Space + Binary-Search Encoder)
# ---------------------------------------------------------------------------

def _encode_slice_page(
    data: bytes,
    *,
    base_fields: dict[str, Any],
    offset: int,
    limit: int | None,
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    """Binary-search UTF-8 page encoder strictly enforcing ``serialized_inner_json_bytes <= effective_budget``.

    - Aligns mid-character ``offset`` forward to the next complete UTF-8 code point.
    - Guarantees forward progress of >= 1 complete UTF-8 code point for non-EOF ``limit=1..3``.
    """
    total_bytes = len(data)
    if offset > total_bytes:
        raise ServiceError(
            "invalid-arguments",
            400,
            {"field": "offset", "offset": offset, "totalBytes": total_bytes},
        )

    start = align_utf8_start(data, offset)
    if start >= total_bytes:
        page: dict[str, Any] = {
            **base_fields,
            "offset": total_bytes,
            "nextOffset": total_bytes,
            "totalBytes": total_bytes,
            "done": True,
            "text": "",
        }
        enc = json.dumps(page, ensure_ascii=False, separators=(",", ":"))
        if serialized_inner_json_bytes(enc) > effective_budget:
            raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
        return page, enc

    eff_limit = min(limit, effective_budget) if limit is not None else effective_budget
    raw_max_end = min(total_bytes, start + max(1, eff_limit))
    first_end = utf8_char_end(data, start)
    max_end = align_utf8_end(data, start, raw_max_end)
    if max_end < first_end:
        max_end = first_end

    def _try_end(end_pos: int) -> tuple[dict[str, Any], str, int]:
        text = data[start:end_pos].decode("utf-8", errors="replace")
        p: dict[str, Any] = {
            **base_fields,
            "offset": start,
            "nextOffset": end_pos,
            "totalBytes": total_bytes,
            "done": end_pos >= total_bytes,
            "text": text,
        }
        enc = json.dumps(p, ensure_ascii=False, separators=(",", ":"))
        return p, enc, serialized_inner_json_bytes(enc)

    first_p, first_enc, first_bytes = _try_end(first_end)
    if first_bytes > effective_budget:
        raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})

    if max_end == first_end:
        return first_p, first_enc

    fast_p, fast_enc, fast_bytes = _try_end(max_end)
    if fast_bytes <= effective_budget:
        return fast_p, fast_enc

    lo = first_end
    hi = max_end
    best_p: dict[str, Any] = first_p
    best_enc: str = first_enc
    while lo <= hi:
        mid = (lo + hi) // 2
        cand = align_utf8_end(data, start, mid)
        if cand < lo:
            cand = utf8_char_end(data, cand)
            if cand > hi:
                break
        p, enc, nbytes = _try_end(cand)
        if nbytes <= effective_budget:
            best_p, best_enc = p, enc
            lo = cand + 1
        else:
            hi = cand - 1

    return best_p, best_enc


def _load_offloaded_raw_arguments_verified(artifacts_dir: Path | None, digest: str) -> str:
    if artifacts_dir is None:
        raise ServiceError("artifact-unavailable", 503, {"digest": digest})
    raw = read_verified_artifact_bytes(artifacts_dir, digest)
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise ServiceError("artifact-unavailable", 503, {"digest": digest}) from None
    if isinstance(parsed, dict) and isinstance(parsed.get("raw"), str):
        return parsed["raw"]
    if isinstance(parsed, str):
        return parsed
    raise ServiceError("artifact-unavailable", 503, {"digest": digest})


def run_recall_message_slice(
    *,
    conversation_id: str,
    message_index: int,
    call_id: str | None,
    offset: int,
    limit: int | None,
    records: Mapping[str, Any],
    artifacts_dir: Path | None,
    effective_budget: int,
) -> tuple[dict[str, Any], str]:
    """Execute MessageSlice mode over message content, ``p1.`` continuation bytes, or ``callId`` rawArguments."""
    msg = records.get(message_key(conversation_id, message_index))
    if not isinstance(msg, dict) or msg.get("role") == "system":
        raise ServiceError("recall-not-found", 404, {"messageIndex": message_index})

    role = str(msg.get("role") or "")

    if call_id is not None:
        if role != "assistant":
            raise ServiceError("recall-not-found", 404, {"messageIndex": message_index, "callId": call_id})
        matched_tc = next(
            (
                tc
                for tc in (msg.get("toolCalls") or ())
                if isinstance(tc, dict) and tc.get("id") == call_id
            ),
            None,
        )
        if matched_tc is None:
            raise ServiceError("recall-not-found", 404, {"messageIndex": message_index, "callId": call_id})

        tc_ref = matched_tc.get("callRef")
        tc_name = str(matched_tc.get("name") or "")
        call_rec = records.get(f"call:{tc_ref}") if isinstance(tc_ref, str) and tc_ref else None

        base_fields: dict[str, Any] = {
            "mode": "message_slice",
            "messageIndex": message_index,
            "role": "assistant",
            "callId": call_id,
            "name": tc_name,
        }
        if isinstance(tc_ref, str) and tc_ref:
            base_fields["callRef"] = tc_ref

        if isinstance(call_rec, dict):
            if call_rec.get("argumentsOversized") is True:
                ov_bytes = (
                    call_rec["argumentsBytes"]
                    if type(call_rec.get("argumentsBytes")) is int and call_rec["argumentsBytes"] >= 0
                    else 0
                )
                if offset > ov_bytes:
                    raise ServiceError(
                        "invalid-arguments",
                        400,
                        {"field": "offset", "offset": offset, "totalBytes": ov_bytes},
                    )
                ov_page: dict[str, Any] = {
                    **base_fields,
                    "oversized": True,
                    "offset": offset,
                    "nextOffset": offset,
                    "totalBytes": ov_bytes,
                    "done": True,
                    "text": "",
                }
                ov_enc = json.dumps(ov_page, ensure_ascii=False, separators=(",", ":"))
                if serialized_inner_json_bytes(ov_enc) > effective_budget:
                    raise ServiceError("invalid-arguments", 400, {"reason": "budget-too-small"})
                return ov_page, ov_enc

            raw_args = call_rec.get("rawArguments")
            if isinstance(raw_args, dict):
                ref_key = "artifactRef" if "artifactRef" in raw_args else ("argumentsRef" if "argumentsRef" in raw_args else None)
                digest = raw_args.get(ref_key) if ref_key else None
                if isinstance(digest, str) and digest:
                    arg_str = _load_offloaded_raw_arguments_verified(artifacts_dir, digest)
                    raw_bytes = sanitize_utf8(arg_str).encode("utf-8")
                    base_fields["artifactRef"] = digest
                else:
                    raw_bytes = sanitize_utf8(str(matched_tc.get("arguments") or "")).encode("utf-8")
            elif isinstance(raw_args, str):
                raw_bytes = sanitize_utf8(raw_args).encode("utf-8")
            else:
                raw_bytes = sanitize_utf8(str(matched_tc.get("arguments") or "")).encode("utf-8")
        else:
            raw_bytes = sanitize_utf8(str(matched_tc.get("arguments") or "")).encode("utf-8")

        return _encode_slice_page(
            raw_bytes,
            base_fields=base_fields,
            offset=offset,
            limit=limit,
            effective_budget=effective_budget,
        )

    # Message content slice (transparently hydrating p1. continuation artifacts when present)
    base_fields = {
        "mode": "message_slice",
        "messageIndex": message_index,
        "role": role,
    }
    if role == "event" and isinstance(msg.get("event"), str):
        base_fields["event"] = msg["event"]
    if role == "tool":
        if isinstance(msg.get("name"), str) and msg["name"]:
            base_fields["name"] = msg["name"]
        if isinstance(msg.get("callId"), str) and msg["callId"]:
            base_fields["callId"] = msg["callId"]
        if isinstance(msg.get("callRef"), str) and msg["callRef"]:
            base_fields["callRef"] = msg["callRef"]
        if msg.get("isError") is True:
            base_fields["isError"] = True

    raw_bytes: bytes | None = None
    if role == "tool" and isinstance(msg.get("callRef"), str) and msg["callRef"]:
        call_rec = records.get(f"call:{msg['callRef']}")
        if isinstance(call_rec, dict) and isinstance(call_rec.get("continuation"), dict):
            cont = call_rec["continuation"]
            digest = cont.get("digest")
            p1 = cont.get("p1")
            if isinstance(digest, str) and digest:
                if artifacts_dir is None:
                    raise ServiceError("artifact-unavailable", 503, {"digest": digest})
                raw_bytes = read_verified_artifact_bytes(artifacts_dir, digest)
                if isinstance(p1, str) and p1:
                    base_fields["artifactRef"] = p1

    if raw_bytes is None:
        raw_bytes = sanitize_utf8(_message_inline_text(msg)).encode("utf-8")

    return _encode_slice_page(
        raw_bytes,
        base_fields=base_fields,
        offset=offset,
        limit=limit,
        effective_budget=effective_budget,
    )


__all__ = [
    "ALLOWED_MODES",
    "B_M",
    "DEFAULT_RANGE_LIMIT",
    "DEFAULT_SEARCH_LIMIT",
    "ECHO_TOOL_NAMES",
    "FIELD_ORDER",
    "FIELD_WEIGHTS",
    "K1_M",
    "LOG2_FRAC_1E4",
    "MAX_QUERY_SERIALIZED_BYTES",
    "MAX_RANGE_LIMIT",
    "MAX_SEARCH_LIMIT",
    "ascii_lower",
    "bm25_idf_1e4",
    "compute_effective_recall_budget",
    "compute_watermark_tag",
    "decode_recall_cursor",
    "encode_recall_cursor",
    "is_cjk_scalar",
    "is_word_scalar",
    "ln_scaled_1e4",
    "parse_recall_arguments",
    "run_recall_message_slice",
    "run_recall_range",
    "run_recall_search",
    "tokenize_text",
]
