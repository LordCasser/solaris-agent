//! Pure incremental HTML Server-Sent Events (§9.2.6) byte-stream framer (Layer 2).
//!
//! Strictly pure: zero `unsafe`, zero clocks (`Instant`), zero diagnostic sinks,
//! zero `transport_diagnostics` / JSON / HTTP / protocol knowledge. Operates purely
//! on raw wire bytes and emits typed [`SseEvent`]s, [`SseFinish`], or [`SseError`].

/// Maximum UTF-8 byte budget for a single unclosed SSE event frame (1 MiB).
pub(crate) const FRAME_LIMIT: u64 = 1_048_576;

/// One completed SSE event dispatched on a blank line or clean whole-line EOF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseEvent {
    pub event: Option<String>,
    pub data: String,
}

/// EOF completion state produced by [`SseParser::finish`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseFinish {
    pub trailing_event: Option<SseEvent>,
    pub truncated_tail: bool,
}

/// Pure framing/decoding failures produced by [`SseParser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SseError {
    InvalidUtf8,
    StreamTooLarge,
    FrameTooLarge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BomState {
    Initial,
    SeenEf,
    SeenEfBb,
    Done,
}

/// Incremental HTML SSE §9.2.6 parser with split-chunk byte-0 UTF-8 BOM stripping,
/// zero-`unsafe` strict incremental UTF-8 decoding, dual stream/frame byte budgets,
/// full `\r\n` / `\n` / `\r` line-ending state machine, and exact EOF tail detection.
pub(crate) struct SseParser {
    stream_limit: u64,
    frame_limit: u64,
    total_bytes: u64,
    frame_bytes: u64,
    bom_state: BomState,
    utf8_pending: [u8; 4],
    utf8_pending_len: usize,
    pending_cr: bool,
    line_buf: String,
    event_type: Option<String>,
    data_lines: Vec<String>,
    has_data: bool,
}

impl SseParser {
    pub(crate) fn new(stream_limit: u64, frame_limit: u64) -> Self {
        Self {
            stream_limit,
            frame_limit,
            total_bytes: 0,
            frame_bytes: 0,
            bom_state: BomState::Initial,
            utf8_pending: [0; 4],
            utf8_pending_len: 0,
            pending_cr: false,
            line_buf: String::new(),
            event_type: None,
            data_lines: Vec::new(),
            has_data: false,
        }
    }

    pub(crate) fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Feed a raw wire byte slice into the incremental SSE parser.
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, SseError> {
        let mut events = Vec::new();
        if chunk.is_empty() {
            return Ok(events);
        }
        self.total_bytes = self.total_bytes.saturating_add(chunk.len() as u64);
        if self.total_bytes > self.stream_limit {
            return Err(SseError::StreamTooLarge);
        }

        let mut remaining = chunk;
        while self.bom_state != BomState::Done && !remaining.is_empty() {
            match self.bom_state {
                BomState::Initial => {
                    if remaining[0] == 0xEF {
                        self.bom_state = BomState::SeenEf;
                        remaining = &remaining[1..];
                    } else {
                        self.bom_state = BomState::Done;
                    }
                }
                BomState::SeenEf => {
                    if remaining[0] == 0xBB {
                        self.bom_state = BomState::SeenEfBb;
                        remaining = &remaining[1..];
                    } else {
                        self.bom_state = BomState::Done;
                        self.decode_utf8(&[0xEF], &mut events)?;
                    }
                }
                BomState::SeenEfBb => {
                    if remaining[0] == 0xBF {
                        // Valid byte-0 UTF-8 BOM stripped cleanly; never strip U+FEFF after byte 0.
                        self.bom_state = BomState::Done;
                        remaining = &remaining[1..];
                    } else {
                        self.bom_state = BomState::Done;
                        self.decode_utf8(&[0xEF, 0xBB], &mut events)?;
                    }
                }
                BomState::Done => break,
            }
        }

        if !remaining.is_empty() {
            self.decode_utf8(remaining, &mut events)?;
        }
        Ok(events)
    }

    /// Flush EOF state: validates any pending BOM/UTF-8 bytes and distinguishes a clean
    /// whole-line trailing event from an unterminated mid-line truncation.
    pub(crate) fn finish(&mut self) -> Result<SseFinish, SseError> {
        let mut dummy = Vec::new();
        match self.bom_state {
            BomState::Initial => {
                self.bom_state = BomState::Done;
            }
            BomState::SeenEf => {
                self.bom_state = BomState::Done;
                self.decode_utf8(&[0xEF], &mut dummy)?;
            }
            BomState::SeenEfBb => {
                self.bom_state = BomState::Done;
                self.decode_utf8(&[0xEF, 0xBB], &mut dummy)?;
            }
            BomState::Done => {}
        }
        if self.utf8_pending_len > 0 {
            return Err(SseError::InvalidUtf8);
        }
        self.pending_cr = false;
        self.frame_bytes = 0;

        if self.line_buf.is_empty() {
            if self.has_data {
                let ev = SseEvent {
                    event: self.event_type.take(),
                    data: self.data_lines.join("\n"),
                };
                self.data_lines.clear();
                self.has_data = false;
                Ok(SseFinish {
                    trailing_event: Some(ev),
                    truncated_tail: false,
                })
            } else {
                self.event_type = None;
                Ok(SseFinish {
                    trailing_event: None,
                    truncated_tail: false,
                })
            }
        } else {
            let line = std::mem::take(&mut self.line_buf);
            let is_standalone_comment = line.starts_with(':') && !self.has_data;
            self.event_type = None;
            self.data_lines.clear();
            self.has_data = false;
            Ok(SseFinish {
                trailing_event: None,
                truncated_tail: !is_standalone_comment,
            })
        }
    }

    fn add_frame_bytes(&mut self, n: u64) -> Result<(), SseError> {
        self.frame_bytes = self.frame_bytes.saturating_add(n);
        if self.frame_bytes > self.frame_limit {
            return Err(SseError::FrameTooLarge);
        }
        Ok(())
    }

    fn decode_utf8(
        &mut self,
        mut input: &[u8],
        events: &mut Vec<SseEvent>,
    ) -> Result<(), SseError> {
        while self.utf8_pending_len > 0 && !input.is_empty() {
            self.utf8_pending[self.utf8_pending_len] = input[0];
            self.utf8_pending_len += 1;
            input = &input[1..];
            match std::str::from_utf8(&self.utf8_pending[..self.utf8_pending_len]) {
                Ok(valid) => {
                    let mut tmp = [0u8; 4];
                    let len = valid.len();
                    tmp[..len].copy_from_slice(valid.as_bytes());
                    self.utf8_pending_len = 0;
                    let s = std::str::from_utf8(&tmp[..len]).expect("just validated UTF-8");
                    self.feed_str(s, events)?;
                    break;
                }
                Err(err) => {
                    if err.error_len().is_some() {
                        return Err(SseError::InvalidUtf8);
                    }
                    // Still an incomplete multi-byte prefix (length <= 3).
                }
            }
        }

        if input.is_empty() {
            return Ok(());
        }

        match std::str::from_utf8(input) {
            Ok(s) => self.feed_str(s, events),
            Err(err) => {
                let valid_len = err.valid_up_to();
                if valid_len > 0 {
                    let prefix = std::str::from_utf8(&input[..valid_len])
                        .expect("valid_up_to guarantees valid UTF-8 prefix");
                    self.feed_str(prefix, events)?;
                }
                if err.error_len().is_some() {
                    return Err(SseError::InvalidUtf8);
                }
                let tail = &input[valid_len..];
                debug_assert!(tail.len() <= 3);
                self.utf8_pending[..tail.len()].copy_from_slice(tail);
                self.utf8_pending_len = tail.len();
                Ok(())
            }
        }
    }

    fn feed_str(&mut self, mut text: &str, events: &mut Vec<SseEvent>) -> Result<(), SseError> {
        if text.is_empty() {
            return Ok(());
        }
        if self.pending_cr {
            self.pending_cr = false;
            if let Some(rest) = text.strip_prefix('\n') {
                if self.has_data || self.event_type.is_some() {
                    self.add_frame_bytes(1)?;
                }
                text = rest;
            }
        }

        let bytes = text.as_bytes();
        let mut start = 0usize;
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\n' || b == b'\r' {
                if i > start {
                    let seg = &text[start..i];
                    self.add_frame_bytes(seg.len() as u64)?;
                    self.line_buf.push_str(seg);
                }
                if self.line_buf.is_empty() {
                    self.frame_bytes = 0;
                    if self.has_data {
                        events.push(SseEvent {
                            event: self.event_type.take(),
                            data: self.data_lines.join("\n"),
                        });
                        self.data_lines.clear();
                        self.has_data = false;
                    } else {
                        self.event_type = None;
                    }
                } else {
                    self.add_frame_bytes(1)?;
                    self.dispatch_line();
                }

                if b == b'\r' {
                    if i + 1 < bytes.len() {
                        if bytes[i + 1] == b'\n' {
                            if self.has_data || self.event_type.is_some() {
                                self.add_frame_bytes(1)?;
                            }
                            i += 2;
                            start = i;
                            continue;
                        }
                    } else {
                        self.pending_cr = true;
                    }
                }
                i += 1;
                start = i;
            } else {
                i += 1;
            }
        }

        if start < bytes.len() {
            let seg = &text[start..];
            self.add_frame_bytes(seg.len() as u64)?;
            self.line_buf.push_str(seg);
        }
        Ok(())
    }

    fn dispatch_line(&mut self) {
        let line = std::mem::take(&mut self.line_buf);
        if line.starts_with(':') {
            if !self.has_data && self.event_type.is_none() {
                self.frame_bytes = 0;
            }
            return;
        }
        let (field, value) = match line.split_once(':') {
            Some((f, rest)) => (f, rest.strip_prefix(' ').unwrap_or(rest)),
            None => (line.as_str(), ""),
        };
        match field {
            "data" => {
                self.data_lines.push(value.to_owned());
                self.has_data = true;
            }
            "event" => {
                self.event_type = Some(value.to_owned());
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FRAME_LIMIT, SseError, SseEvent, SseFinish, SseParser};

    #[test]
    fn strips_split_chunk_byte0_bom_only_and_preserves_midstream_feff() {
        // Split BOM across 3 single-byte chunks followed by an event containing U+FEFF inside data.
        let mut p = SseParser::new(1024, FRAME_LIMIT);
        assert!(p.push(&[0xEF]).unwrap().is_empty());
        assert!(p.push(&[0xBB]).unwrap().is_empty());
        assert!(p.push(&[0xBF]).unwrap().is_empty());
        let evs = p.push("data: \u{FEFF}ok\n\n".as_bytes()).unwrap();
        assert_eq!(
            evs,
            vec![SseEvent {
                event: None,
                data: "\u{FEFF}ok".to_owned(),
            }]
        );
        assert_eq!(
            p.finish().unwrap(),
            SseFinish {
                trailing_event: None,
                truncated_tail: false,
            }
        );

        // Non-BOM starting with 0xEF (U+FF01 '！' = EF BC 81) must NOT be stripped.
        let mut p2 = SseParser::new(1024, FRAME_LIMIT);
        let mut raw = "！".as_bytes().to_vec();
        raw.extend_from_slice(b"\ndata: hi\n\n");
        let mut out = Vec::new();
        for b in &raw {
            out.extend(p2.push(&[*b]).unwrap());
        }
        assert_eq!(
            out,
            vec![SseEvent {
                event: None,
                data: "hi".to_owned(),
            }]
        );

        // Incomplete BOM prefix at EOF -> InvalidUtf8.
        let mut p3 = SseParser::new(1024, FRAME_LIMIT);
        assert!(p3.push(&[0xEF, 0xBB]).unwrap().is_empty());
        assert_eq!(p3.finish(), Err(SseError::InvalidUtf8));
    }

    #[test]
    fn decodes_multibyte_utf8_across_arbitrary_byte_splits_and_rejects_invalid_utf8() {
        let payload = "data: 你好😀世界\n\n".as_bytes();
        let mut p = SseParser::new(1024, FRAME_LIMIT);
        let mut out = Vec::new();
        for b in payload {
            out.extend(p.push(&[*b]).unwrap());
        }
        assert_eq!(
            out,
            vec![SseEvent {
                event: None,
                data: "你好😀世界".to_owned(),
            }]
        );

        // Invalid UTF-8 byte mid-stream.
        let mut bad = SseParser::new(1024, FRAME_LIMIT);
        assert_eq!(bad.push(b"data: \xff\n\n"), Err(SseError::InvalidUtf8));

        // Truncated multi-byte sequence at EOF.
        let mut eof_bad = SseParser::new(1024, FRAME_LIMIT);
        assert!(eof_bad.push(&[b'd', b'a', b't', b'a', b':', b' ', 0xE4, 0xB8]).unwrap().is_empty());
        assert_eq!(eof_bad.finish(), Err(SseError::InvalidUtf8));
    }

    #[test]
    fn supports_crlf_lf_cr_mixed_and_cross_chunk_line_endings_and_bare_data() {
        let mut p = SseParser::new(4096, FRAME_LIMIT);
        let mut out = Vec::new();
        for chunk in [
            &b"event: custom \r"[..],
            &b"\ndata: a\r"[..],
            &b"\rdata\n"[..],
            &b"data:  two\r\n"[..],
            &b"\ndata:\ttab\r"[..],
            &b"\n\r"[..],
            &b"\n"[..],
        ] {
            out.extend(p.push(chunk).unwrap());
        }
        assert_eq!(
            out,
            vec![
                SseEvent {
                    event: Some("custom ".to_owned()),
                    data: "a".to_owned(),
                },
                SseEvent {
                    event: None,
                    data: "\n two".to_owned(),
                },
                SseEvent {
                    event: None,
                    data: "\ttab".to_owned(),
                },
            ]
        );
        assert_eq!(
            p.finish().unwrap(),
            SseFinish {
                trailing_event: None,
                truncated_tail: false,
            }
        );
    }

    #[test]
    fn enforces_frame_and_stream_limits_without_penalizing_standalone_comments() {
        // Standalone keep-alive comments reset frame_bytes when no event is open.
        let mut p = SseParser::new(10_000, 64);
        for _ in 0..50 {
            assert!(p.push(b": keep-alive\n").unwrap().is_empty());
        }
        let evs = p.push(b"data: ok\n\n").unwrap();
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].data, "ok");

        // Single comment line exceeding frame_limit STILL fails FrameTooLarge.
        let mut p_big_comment = SseParser::new(10_000, 16);
        assert_eq!(
            p_big_comment.push(b": 0123456789abcdef\n"),
            Err(SseError::FrameTooLarge)
        );

        // Repeated `data:\n` lines count EOL bytes and trip FrameTooLarge.
        let mut p_eol = SseParser::new(10_000, 18);
        assert!(p_eol.push(b"data:\ndata:\ndata:\n").unwrap().is_empty()); // 18 bytes exact
        assert_eq!(p_eol.push(b"data:\n"), Err(SseError::FrameTooLarge));

        // Total byte limit trips StreamTooLarge.
        let mut p_stream = SseParser::new(10, 64);
        assert_eq!(p_stream.push(b"data: 12345"), Err(SseError::StreamTooLarge));
    }

    #[test]
    fn distinguishes_eof_whole_line_flush_vs_mid_line_truncation() {
        // Whole line terminated by \n without blank line -> trailing_event flushed cleanly.
        let mut p1 = SseParser::new(1024, FRAME_LIMIT);
        assert!(p1.push(b"event: done\ndata: {\"ok\":true}\n").unwrap().is_empty());
        assert_eq!(
            p1.finish().unwrap(),
            SseFinish {
                trailing_event: Some(SseEvent {
                    event: Some("done".to_owned()),
                    data: "{\"ok\":true}".to_owned(),
                }),
                truncated_tail: false,
            }
        );

        // Unterminated data line -> truncated_tail = true.
        let mut p2 = SseParser::new(1024, FRAME_LIMIT);
        assert!(p2.push(b"data: {\"half").unwrap().is_empty());
        assert_eq!(
            p2.finish().unwrap(),
            SseFinish {
                trailing_event: None,
                truncated_tail: true,
            }
        );

        // Unterminated standalone comment without open data -> NOT truncated.
        let mut p3 = SseParser::new(1024, FRAME_LIMIT);
        assert!(p3.push(b": trailing comment").unwrap().is_empty());
        assert_eq!(
            p3.finish().unwrap(),
            SseFinish {
                trailing_event: None,
                truncated_tail: false,
            }
        );

        // Unterminated comment AFTER open data -> truncated_tail = true.
        let mut p4 = SseParser::new(1024, FRAME_LIMIT);
        assert!(p4.push(b"data: partial\n: trailing").unwrap().is_empty());
        assert_eq!(
            p4.finish().unwrap(),
            SseFinish {
                trailing_event: None,
                truncated_tail: true,
            }
        );
    }
}
