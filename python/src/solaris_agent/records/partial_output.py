"""Streaming-time bounded partial-output buffer for cancelled turns (strictly Layer 1, zero I/O)."""

from typing import Any

from ..util.json_copy import (
    sanitize_utf8,
    serialized_inner_json_bytes,
    serialized_prefix,
)

MAX_PARTIAL_OUTPUT_TEXT_BYTES = 65_536
MAX_PARTIAL_OUTPUT_REASONING_BYTES = 32_768
MAX_PARTIAL_OUTPUT_BLOCKS = 64

__all__ = [
    "MAX_PARTIAL_OUTPUT_BLOCKS",
    "MAX_PARTIAL_OUTPUT_REASONING_BYTES",
    "MAX_PARTIAL_OUTPUT_TEXT_BYTES",
    "PartialOutputBuffer",
    "materialize_turn_partial_output",
]


class PartialOutputBuffer:
    """Streaming-time bounded collector for visible ``text`` / ``reasoning`` deltas on one attempt.

    Enforces independent ``serialized_inner_json_bytes`` budgets (64 KiB text, 32 KiB reasoning),
    strict per-kind prefix monotonicity after overflow, UTF-8 / lone-surrogate sanitization,
    and a 64-block cap so cancelled ``TurnRecord.partialOutput`` stays well below 512 KiB.
    """

    __slots__ = (
        "request_ref",
        "attempt",
        "_blocks",
        "_used_bytes",
        "_exhausted",
        "_truncated",
    )

    def __init__(self, request_ref: str, attempt: int) -> None:
        self.request_ref = request_ref
        self.attempt = attempt
        self._blocks: list[dict[str, Any]] = []
        self._used_bytes: dict[str, int] = {"text": 0, "reasoning": 0}
        self._exhausted: dict[str, bool] = {"text": False, "reasoning": False}
        self._truncated = False

    def push(self, kind: str, block_index: int, raw_text: str) -> None:
        """Append one streamed delta chunk while enforcing budgets and strict prefix monotonicity."""
        if kind not in ("text", "reasoning"):
            return
        if not isinstance(raw_text, str) or not raw_text:
            return
        clean = sanitize_utf8(raw_text)
        if not clean:
            return

        if self._exhausted[kind]:
            self._truncated = True
            return

        can_merge = (
            bool(self._blocks)
            and self._blocks[-1]["type"] == kind
            and self._blocks[-1]["block_index"] == block_index
        )
        if not can_merge and len(self._blocks) >= MAX_PARTIAL_OUTPUT_BLOCKS:
            self._truncated = True
            return

        cap = (
            MAX_PARTIAL_OUTPUT_TEXT_BYTES
            if kind == "text"
            else MAX_PARTIAL_OUTPUT_REASONING_BYTES
        )
        remaining = cap - self._used_bytes[kind]
        chunk_bytes = serialized_inner_json_bytes(clean)

        if chunk_bytes <= remaining:
            piece = clean
            piece_bytes = chunk_bytes
        else:
            self._truncated = True
            self._exhausted[kind] = True
            piece = serialized_prefix(clean, remaining)
            if not piece:
                return
            piece_bytes = serialized_inner_json_bytes(piece)

        if can_merge:
            self._blocks[-1]["chunks"].append(piece)
        else:
            self._blocks.append({
                "type": kind,
                "block_index": block_index,
                "chunks": [piece],
            })
        self._used_bytes[kind] += piece_bytes

    def finalize(self) -> dict[str, Any] | None:
        """Freeze a wire-stripped partial-output draft, or ``None`` if no visible deltas were retained."""
        if not self._blocks:
            return None
        blocks: list[dict[str, str]] = []
        text_parts: list[str] = []
        for entry in self._blocks:
            joined = "".join(entry["chunks"])
            if not joined:
                continue
            btype = entry["type"]
            blocks.append({"type": btype, "text": joined})
            if btype == "text":
                text_parts.append(joined)
        if not blocks:
            return None
        return {
            "text": "".join(text_parts),
            "blocks": blocks,
            "requestRef": self.request_ref,
            "attempt": self.attempt,
            "truncated": self._truncated,
        }


def materialize_turn_partial_output(
    draft: dict[str, Any],
    message_count: int,
) -> dict[str, Any]:
    """Attach ``afterMessageIndex`` to a finalized partial-output draft for ``TurnRecord`` persistence."""
    after_index: int | None = message_count - 1 if message_count > 0 else None
    return {
        "text": draft["text"],
        "blocks": [{"type": b["type"], "text": b["text"]} for b in draft["blocks"]],
        "requestRef": draft["requestRef"],
        "attempt": draft["attempt"],
        "afterMessageIndex": after_index,
        "truncated": bool(draft["truncated"]),
    }
