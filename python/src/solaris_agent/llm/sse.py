"""Pure incremental HTML SSE 9.2.6 frame parser (byte-stream -> SseEvent).

Design purity boundary:
- ZERO imports from ``transport_diagnostics``, ``errors``, clocks, or diagnostic sinks.
- ZERO JSON, HTTP, or model-protocol awareness.
- Operates solely on incoming byte chunks and produces typed ``SseEvent`` /
  ``SseFinish`` values or typed ``SseError`` subclasses.
"""

import codecs
from dataclasses import dataclass

FRAME_LIMIT: int = 1_048_576  # 1 MiB per open SSE event frame (UTF-8 bytes)


class SseError(Exception):
    """Base class for pure SSE transport/framing violations."""


class SseInvalidUtf8Error(SseError):
    """Stream contained invalid UTF-8 bytes or ended mid-codepoint."""


class SseStreamTooLargeError(SseError):
    """Cumulative raw stream byte count exceeded ``stream_limit``."""


class SseFrameTooLargeError(SseError):
    """Open SSE frame (or single line) exceeded ``frame_limit`` UTF-8 bytes."""


@dataclass(frozen=True, slots=True)
class SseEvent:
    """One dispatched HTML SSE event carrying optional ``event`` type and joined ``data``."""

    event: str | None
    data: str


@dataclass(frozen=True, slots=True)
class SseFinish:
    """EOF result distinguishing a flushable whole-line event from a truncated mid-line tail."""

    trailing_event: SseEvent | None
    truncated_tail: bool


class SseParser:
    """Incremental HTML SSE §9.2.6 parser with byte-0 BOM stripping and UTF-8 byte limits."""

    def __init__(self, *, stream_limit: int, frame_limit: int = FRAME_LIMIT) -> None:
        self._stream_limit = stream_limit
        self._frame_limit = frame_limit
        self._total_bytes = 0
        self._frame_bytes = 0
        # 0 = Initial, 1 = Seen 0xEF, 2 = Seen 0xEF 0xBB, 3 = Done
        self._bom_state = 0
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="strict")
        self._line_parts: list[str] = []
        self._pending_cr = False
        self._event_type: str | None = None
        self._data_lines: list[str] = []
        self._has_data = False
        self._finished = False

    @property
    def total_bytes(self) -> int:
        """Total raw transport bytes ingested so far (including any leading UTF-8 BOM)."""
        return self._total_bytes

    def _strip_leading_bom(self, chunk: bytes) -> bytes:
        """Strip an optional UTF-8 BOM (EF BB BF) only at stream byte offset 0, even across splits."""
        if self._bom_state == 3 or not chunk:
            return chunk
        pos = 0
        n = len(chunk)
        if self._bom_state == 0:
            if chunk[0] == 0xEF:
                self._bom_state = 1
                pos = 1
                if pos == n:
                    return b""
            else:
                self._bom_state = 3
                return chunk
        if self._bom_state == 1:
            if chunk[pos] == 0xBB:
                self._bom_state = 2
                pos += 1
                if pos == n:
                    return b""
            else:
                self._bom_state = 3
                return b"\xef" + chunk[pos:]
        if self._bom_state == 2:
            if chunk[pos] == 0xBF:
                self._bom_state = 3
                return chunk[pos + 1 :]
            self._bom_state = 3
            return b"\xef\xbb" + chunk[pos:]
        return chunk

    def _dispatch_line(self, line: str, eol_bytes: int, events: list[SseEvent]) -> None:
        # Blank line: dispatch buffered event (if any) and reset frame budget.
        if not line:
            self._frame_bytes = 0
            if self._has_data:
                events.append(
                    SseEvent(event=self._event_type, data="\n".join(self._data_lines))
                )
                self._data_lines.clear()
                self._has_data = False
            self._event_type = None
            return

        # Comment line: ignored. Standalone keepalive comments outside an open event
        # reset the frame budget (after the line's own byte length was verified <= limit).
        if line.startswith(":"):
            if not self._has_data and self._event_type is None:
                self._frame_bytes = 0
            else:
                self._frame_bytes += eol_bytes
                if self._frame_bytes > self._frame_limit:
                    raise SseFrameTooLargeError()
            return

        # Standard SSE field line; EOL bytes inside an open frame count toward frame_limit.
        self._frame_bytes += eol_bytes
        if self._frame_bytes > self._frame_limit:
            raise SseFrameTooLargeError()

        colon = line.find(":")
        if colon == -1:
            field = line
            value = ""
        else:
            field = line[:colon]
            value = line[colon + 1 :]
            if value.startswith(" "):
                value = value[1:]

        if field == "data":
            self._data_lines.append(value)
            self._has_data = True
        elif field == "event":
            self._event_type = value
        # Other fields (id, retry, unknown) are ignored per spec.

    def push(self, chunk: bytes) -> list[SseEvent]:
        """Ingest one raw byte chunk and return all complete SSE events dispatched."""
        if self._finished:
            raise RuntimeError("SseParser.push() called after finish()")
        if not chunk:
            return []

        self._total_bytes += len(chunk)
        if self._total_bytes > self._stream_limit:
            raise SseStreamTooLargeError()

        payload = self._strip_leading_bom(chunk)
        if not payload:
            return []

        try:
            text = self._decoder.decode(payload, final=False)
        except UnicodeDecodeError:
            raise SseInvalidUtf8Error() from None
        if not text:
            return []

        events: list[SseEvent] = []
        i = 0
        n = len(text)

        if self._pending_cr:
            self._pending_cr = False
            if text[0] == "\n":
                # Complete cross-chunk CRLF. Only count the LF byte if still inside an open frame.
                if self._frame_bytes > 0:
                    self._frame_bytes += 1
                    if self._frame_bytes > self._frame_limit:
                        raise SseFrameTooLargeError()
                i = 1

        while i < n:
            pos_n = text.find("\n", i)
            pos_r = text.find("\r", i)
            if pos_n == -1 and pos_r == -1:
                seg = text[i:]
                self._frame_bytes += len(seg.encode("utf-8"))
                if self._frame_bytes > self._frame_limit:
                    raise SseFrameTooLargeError()
                self._line_parts.append(seg)
                break

            if pos_n == -1:
                eol = pos_r
            elif pos_r == -1:
                eol = pos_n
            else:
                eol = pos_n if pos_n < pos_r else pos_r

            seg = text[i:eol]
            if seg:
                self._frame_bytes += len(seg.encode("utf-8"))
                if self._frame_bytes > self._frame_limit:
                    raise SseFrameTooLargeError()
                self._line_parts.append(seg)

            if text[eol] == "\r":
                if eol + 1 < n and text[eol + 1] == "\n":
                    eol_bytes = 2
                    next_i = eol + 2
                else:
                    eol_bytes = 1
                    next_i = eol + 1
                    if next_i == n:
                        self._pending_cr = True
            else:
                eol_bytes = 1
                next_i = eol + 1

            line = "".join(self._line_parts)
            self._line_parts.clear()
            self._dispatch_line(line, eol_bytes, events)
            i = next_i

        return events

    def finish(self) -> SseFinish:
        """Finalize incremental decoding at EOF, flushing whole-line events or signaling truncation."""
        if self._finished:
            return SseFinish(trailing_event=None, truncated_tail=False)
        self._finished = True

        bom_tail = b""
        if self._bom_state == 1:
            bom_tail = b"\xef"
        elif self._bom_state == 2:
            bom_tail = b"\xef\xbb"
        self._bom_state = 3

        try:
            tail = self._decoder.decode(bom_tail, final=True)
        except UnicodeDecodeError:
            raise SseInvalidUtf8Error() from None

        if tail:
            self._frame_bytes += len(tail.encode("utf-8"))
            if self._frame_bytes > self._frame_limit:
                raise SseFrameTooLargeError()
            self._line_parts.append(tail)

        if not self._line_parts:
            if self._has_data:
                ev = SseEvent(event=self._event_type, data="\n".join(self._data_lines))
                self._data_lines.clear()
                self._has_data = False
                self._event_type = None
                return SseFinish(trailing_event=ev, truncated_tail=False)
            return SseFinish(trailing_event=None, truncated_tail=False)

        line = "".join(self._line_parts)
        self._line_parts.clear()
        if line.startswith(":") and not self._has_data:
            return SseFinish(trailing_event=None, truncated_tail=False)
        return SseFinish(trailing_event=None, truncated_tail=True)
