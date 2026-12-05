package wire

import (
	stderrors "errors"
	"strings"
	"unicode/utf8"
)

// FrameLimit is the maximum UTF-8 byte budget for a single unclosed SSE event frame (1 MiB).
const FrameLimit uint64 = 1_048_576

// Pure framing/decoding errors returned by SSEParser.
var (
	ErrSSEInvalidUTF8    = stderrors.New("sse: invalid utf-8")
	ErrSSEStreamTooLarge = stderrors.New("sse: stream too large")
	ErrSSEFrameTooLarge  = stderrors.New("sse: frame too large")
)

// SSEEvent represents one completed Server-Sent Event dispatched on a blank line or clean whole-line EOF.
type SSEEvent struct {
	Event    string
	HasEvent bool
	ID       string
	HasID    bool
	Data     string
}

// SSEFinish captures EOF flush results from SSEParser.Finish.
type SSEFinish struct {
	TrailingEvent *SSEEvent
	TruncatedTail bool
}

type bomState uint8

const (
	bomInitial bomState = iota
	bomSeenEF
	bomSeenEFBB
	bomDone
)

// SSEParser is a pure incremental HTML SSE §9.2.6 byte-stream parser with split-chunk byte-0
// UTF-8 BOM stripping, strict incremental UTF-8 validation, dual stream/frame byte ceilings,
// full CRLF/LF/CR line-ending handling, `event:`/`id:`/`data:`/`:` comment handling, and exact
// EOF whole-line vs mid-line truncation detection.
type SSEParser struct {
	streamLimit    uint64
	frameLimit     uint64
	totalBytes     uint64
	frameBytes     uint64
	bom            bomState
	utf8Pending    [4]byte
	utf8PendingLen int
	pendingCR      bool
	lineBuf        strings.Builder
	eventType      string
	hasEventType   bool
	lastEventID    string
	hasEventID     bool
	dataLines      []string
	hasData        bool
}

// NewSSEParser constructs an SSEParser enforcing streamLimit total bytes and frameLimit per-frame bytes.
func NewSSEParser(streamLimit, frameLimit uint64) *SSEParser {
	return &SSEParser{
		streamLimit: streamLimit,
		frameLimit:  frameLimit,
		bom:         bomInitial,
	}
}

// TotalBytes returns the total raw wire bytes fed into the parser so far.
func (p *SSEParser) TotalBytes() uint64 {
	return p.totalBytes
}

// Push feeds a raw wire byte slice into the incremental SSE parser and returns completed events.
func (p *SSEParser) Push(chunk []byte) ([]SSEEvent, error) {
	if len(chunk) == 0 {
		return nil, nil
	}
	p.totalBytes = saturatingAddUint64(p.totalBytes, uint64(len(chunk)))
	if p.totalBytes > p.streamLimit {
		return nil, ErrSSEStreamTooLarge
	}

	var events []SSEEvent
	remaining := chunk
	for p.bom != bomDone && len(remaining) > 0 {
		switch p.bom {
		case bomInitial:
			if remaining[0] == 0xEF {
				p.bom = bomSeenEF
				remaining = remaining[1:]
			} else {
				p.bom = bomDone
			}
		case bomSeenEF:
			if remaining[0] == 0xBB {
				p.bom = bomSeenEFBB
				remaining = remaining[1:]
			} else {
				p.bom = bomDone
				if err := p.decodeUTF8([]byte{0xEF}, &events); err != nil {
					return nil, err
				}
			}
		case bomSeenEFBB:
			if remaining[0] == 0xBF {
				// Valid byte-0 UTF-8 BOM stripped cleanly; never strip U+FEFF after byte 0.
				p.bom = bomDone
				remaining = remaining[1:]
			} else {
				p.bom = bomDone
				if err := p.decodeUTF8([]byte{0xEF, 0xBB}, &events); err != nil {
					return nil, err
				}
			}
		}
	}

	if len(remaining) > 0 {
		if err := p.decodeUTF8(remaining, &events); err != nil {
			return nil, err
		}
	}
	return events, nil
}

// Finish flushes EOF state, rejecting any incomplete BOM or trailing UTF-8 sequence as
// ErrSSEInvalidUTF8 and distinguishing a clean whole-line trailing event from mid-line truncation.
func (p *SSEParser) Finish() (SSEFinish, error) {
	var dummy []SSEEvent
	switch p.bom {
	case bomInitial:
		p.bom = bomDone
	case bomSeenEF:
		p.bom = bomDone
		if err := p.decodeUTF8([]byte{0xEF}, &dummy); err != nil {
			return SSEFinish{}, err
		}
	case bomSeenEFBB:
		p.bom = bomDone
		if err := p.decodeUTF8([]byte{0xEF, 0xBB}, &dummy); err != nil {
			return SSEFinish{}, err
		}
	}
	if p.utf8PendingLen > 0 {
		return SSEFinish{}, ErrSSEInvalidUTF8
	}
	p.pendingCR = false
	p.frameBytes = 0

	if p.lineBuf.Len() == 0 {
		if p.hasData {
			ev := p.takeEvent()
			return SSEFinish{TrailingEvent: &ev, TruncatedTail: false}, nil
		}
		p.eventType = ""
		p.hasEventType = false
		return SSEFinish{}, nil
	}

	line := p.lineBuf.String()
	p.lineBuf.Reset()
	isStandaloneComment := strings.HasPrefix(line, ":") && !p.hasData
	p.eventType = ""
	p.hasEventType = false
	p.dataLines = p.dataLines[:0]
	p.hasData = false
	return SSEFinish{
		TrailingEvent: nil,
		TruncatedTail: !isStandaloneComment,
	}, nil
}

func (p *SSEParser) addFrameBytes(n uint64) error {
	p.frameBytes = saturatingAddUint64(p.frameBytes, n)
	if p.frameBytes > p.frameLimit {
		return ErrSSEFrameTooLarge
	}
	return nil
}

func (p *SSEParser) takeEvent() SSEEvent {
	ev := SSEEvent{
		Event:    p.eventType,
		HasEvent: p.hasEventType,
		ID:       p.lastEventID,
		HasID:    p.hasEventID,
		Data:     strings.Join(p.dataLines, "\n"),
	}
	p.eventType = ""
	p.hasEventType = false
	p.dataLines = p.dataLines[:0]
	p.hasData = false
	return ev
}

func (p *SSEParser) decodeUTF8(input []byte, events *[]SSEEvent) error {
	for p.utf8PendingLen > 0 && len(input) > 0 {
		p.utf8Pending[p.utf8PendingLen] = input[0]
		p.utf8PendingLen++
		input = input[1:]

		buf := p.utf8Pending[:p.utf8PendingLen]
		if utf8.FullRune(buf) {
			r, size := utf8.DecodeRune(buf)
			if r == utf8.RuneError && size == 1 {
				return ErrSSEInvalidUTF8
			}
			s := string(buf[:size])
			p.utf8PendingLen = 0
			if err := p.feedStr(s, events); err != nil {
				return err
			}
			break
		}
		if !isValidUTF8Prefix(buf) {
			return ErrSSEInvalidUTF8
		}
	}

	if len(input) == 0 {
		return nil
	}

	if utf8.Valid(input) {
		return p.feedStr(string(input), events)
	}

	// Scan to the first invalid byte; only a valid incomplete trailing sequence (<= 3 bytes)
	// at the end of input may be buffered into utf8Pending.
	i := 0
	for i < len(input) {
		if input[i] < utf8.RuneSelf {
			i++
			continue
		}
		if !utf8.FullRune(input[i:]) {
			tail := input[i:]
			if len(tail) > 3 || !isValidUTF8Prefix(tail) {
				return ErrSSEInvalidUTF8
			}
			if i > 0 {
				if err := p.feedStr(string(input[:i]), events); err != nil {
					return err
				}
			}
			copy(p.utf8Pending[:], tail)
			p.utf8PendingLen = len(tail)
			return nil
		}
		r, size := utf8.DecodeRune(input[i:])
		if r == utf8.RuneError && size == 1 {
			return ErrSSEInvalidUTF8
		}
		i += size
	}
	return p.feedStr(string(input), events)
}

// isValidUTF8Prefix reports whether b (length 1..3) is a valid incomplete RFC 3629 UTF-8 prefix.
func isValidUTF8Prefix(b []byte) bool {
	if len(b) == 0 || len(b) > 3 {
		return false
	}
	b0 := b[0]
	switch {
	case b0 >= 0xC2 && b0 <= 0xDF:
		return len(b) == 1
	case b0 == 0xE0:
		if len(b) == 1 {
			return true
		}
		return len(b) == 2 && b[1] >= 0xA0 && b[1] <= 0xBF
	case (b0 >= 0xE1 && b0 <= 0xEC) || (b0 >= 0xEE && b0 <= 0xEF):
		if len(b) == 1 {
			return true
		}
		return len(b) == 2 && b[1] >= 0x80 && b[1] <= 0xBF
	case b0 == 0xED:
		if len(b) == 1 {
			return true
		}
		return len(b) == 2 && b[1] >= 0x80 && b[1] <= 0x9F
	case b0 == 0xF0:
		if len(b) == 1 {
			return true
		}
		if b[1] < 0x90 || b[1] > 0xBF {
			return false
		}
		return len(b) == 2 || (b[2] >= 0x80 && b[2] <= 0xBF)
	case b0 >= 0xF1 && b0 <= 0xF3:
		if len(b) == 1 {
			return true
		}
		if b[1] < 0x80 || b[1] > 0xBF {
			return false
		}
		return len(b) == 2 || (b[2] >= 0x80 && b[2] <= 0xBF)
	case b0 == 0xF4:
		if len(b) == 1 {
			return true
		}
		if b[1] < 0x80 || b[1] > 0x8F {
			return false
		}
		return len(b) == 2 || (b[2] >= 0x80 && b[2] <= 0xBF)
	default:
		return false
	}
}

func (p *SSEParser) feedStr(text string, events *[]SSEEvent) error {
	if text == "" {
		return nil
	}
	if p.pendingCR {
		p.pendingCR = false
		if rest, ok := strings.CutPrefix(text, "\n"); ok {
			if p.hasData || p.hasEventType {
				if err := p.addFrameBytes(1); err != nil {
					return err
				}
			}
			text = rest
		}
	}

	start := 0
	for i := 0; i < len(text); {
		b := text[i]
		if b == '\n' || b == '\r' {
			if i > start {
				seg := text[start:i]
				if err := p.addFrameBytes(uint64(len(seg))); err != nil {
					return err
				}
				p.lineBuf.WriteString(seg)
			}
			if p.lineBuf.Len() == 0 {
				p.frameBytes = 0
				if p.hasData {
					*events = append(*events, p.takeEvent())
				} else {
					p.eventType = ""
					p.hasEventType = false
				}
			} else {
				if err := p.addFrameBytes(1); err != nil {
					return err
				}
				p.dispatchLine()
			}

			if b == '\r' {
				if i+1 < len(text) {
					if text[i+1] == '\n' {
						if p.hasData || p.hasEventType {
							if err := p.addFrameBytes(1); err != nil {
								return err
							}
						}
						i += 2
						start = i
						continue
					}
				} else {
					p.pendingCR = true
				}
			}
			i++
			start = i
		} else {
			i++
		}
	}

	if start < len(text) {
		seg := text[start:]
		if err := p.addFrameBytes(uint64(len(seg))); err != nil {
			return err
		}
		p.lineBuf.WriteString(seg)
	}
	return nil
}

func (p *SSEParser) dispatchLine() {
	line := p.lineBuf.String()
	p.lineBuf.Reset()
	if strings.HasPrefix(line, ":") {
		if !p.hasData && !p.hasEventType {
			p.frameBytes = 0
		}
		return
	}
	field, value, found := strings.Cut(line, ":")
	if found {
		value = strings.TrimPrefix(value, " ")
	} else {
		value = ""
	}
	switch field {
	case "data":
		p.dataLines = append(p.dataLines, value)
		p.hasData = true
	case "event":
		p.eventType = value
		p.hasEventType = true
	case "id":
		if !strings.ContainsRune(value, '\x00') {
			p.lastEventID = value
			p.hasEventID = true
		}
	}
}

func saturatingAddUint64(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}
