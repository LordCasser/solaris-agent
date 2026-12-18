package wire

import (
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var rawErrorRequestIDHeaders = [...]string{
	"x-request-id",
	"request-id",
	"openai-request-id",
	"anthropic-request-id",
	"cf-ray",
}

func intPtr(v int) *int {
	return &v
}

func boundedHeaderValue(raw string) string {
	return errors.TruncateUpstreamMessage(raw, errors.MaxRawErrorHeaderBytes)
}

func extractRequestID(h http.Header) string {
	if h == nil {
		return ""
	}
	for _, key := range rawErrorRequestIDHeaders {
		if val := boundedHeaderValue(h.Get(key)); val != "" {
			return val
		}
	}
	return ""
}

func extractContentType(h http.Header) string {
	if h == nil {
		return ""
	}
	return boundedHeaderValue(h.Get("Content-Type"))
}

func extractRetryAfter(h http.Header) string {
	if h == nil {
		return ""
	}
	return boundedHeaderValue(h.Get("Retry-After"))
}

func sseHTTPStatus(resp *http.Response) int {
	if resp != nil && resp.StatusCode > 0 {
		return resp.StatusCode
	}
	return http.StatusOK
}

// boundRawBodyBytes preserves raw upstream bytes verbatim (zero SDK redaction, preserving
// whitespace, HTML, and non-JSON text) while guaranteeing valid UTF-8 truncated on a rune
// boundary to at most limit bytes.
func boundRawBodyBytes(sample []byte, limit int, alreadyTruncated bool) (string, bool) {
	if len(sample) == 0 || limit <= 0 {
		return "", alreadyTruncated
	}
	truncated := alreadyTruncated
	if len(sample) > limit {
		sample = sample[:limit]
		truncated = true
	}
	if utf8.Valid(sample) {
		return string(sample), truncated
	}
	if truncated {
		for trim := 1; trim <= 3 && trim <= len(sample); trim++ {
			cand := sample[:len(sample)-trim]
			if utf8.Valid(cand) && isValidUTF8Prefix(sample[len(sample)-trim:]) {
				return string(cand), true
			}
		}
	}
	cleaned := strings.ToValidUTF8(string(sample), "\uFFFD")
	if len(cleaned) <= limit {
		return cleaned, truncated
	}
	end := limit
	for end > 0 && !utf8.RuneStart(cleaned[end]) {
		end--
	}
	return cleaned[:end], true
}

// boundRawBodyString preserves raw SSE frame text verbatim while guaranteeing valid UTF-8
// truncated on a rune boundary to at most limit bytes.
func boundRawBodyString(data string, limit int) (string, bool) {
	if data == "" || limit <= 0 {
		return "", false
	}
	s := data
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= limit {
		return s, false
	}
	end := limit
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end], true
}

func decodeRawJSON(body string, truncated bool) any {
	if truncated || body == "" {
		return nil
	}
	parsed, err := util.DecodeStrictJSON([]byte(body))
	if err != nil {
		return nil
	}
	return parsed
}

func isAuthorityTerminator(r rune) bool {
	switch r {
	case '/', '?', '#', '"', '\'', ',', ';', ')', '<', '>':
		return true
	default:
		return unicode.IsSpace(r)
	}
}

func findAuthorityEnd(afterScheme string) int {
	limit := len(afterScheme)
	if nextScheme := strings.Index(afterScheme, "://"); nextScheme >= 0 {
		limit = nextScheme
	}
	for i, r := range afterScheme[:limit] {
		if isAuthorityTerminator(r) {
			return i
		}
	}
	return limit
}

// scrubCauseCredentials linearly scans every `://` authority segment and replaces credentials
// up to the LAST `@` inside that authority with `***`, safely handling unencoded `@` in
// passwords, adjacent URLs, IPv6 brackets, `%40`, and `@` in query/fragment segments.
func scrubCauseCredentials(input string) string {
	if !strings.Contains(input, "://") || !strings.ContainsRune(input, '@') {
		return input
	}
	var out strings.Builder
	out.Grow(len(input))
	pos := 0
	for {
		rel := strings.Index(input[pos:], "://")
		if rel < 0 {
			out.WriteString(input[pos:])
			break
		}
		schemeEnd := pos + rel + 3
		out.WriteString(input[pos:schemeEnd])

		afterScheme := input[schemeEnd:]
		authEnd := findAuthorityEnd(afterScheme)
		authority := afterScheme[:authEnd]
		if at := strings.LastIndexByte(authority, '@'); at >= 0 {
			out.WriteString("***")
			out.WriteString(authority[at:])
		} else {
			out.WriteString(authority)
		}
		pos = schemeEnd + authEnd
	}
	return out.String()
}

// scrubAndBoundCause formats an underlying transport or stream-read error for UpstreamRawError.Cause,
// replacing any `://userinfo@` credentials with `://***@` and bounding to <= 4096 UTF-8 bytes.
func scrubAndBoundCause(err error) string {
	if err == nil {
		return ""
	}
	scrubbed := scrubCauseCredentials(err.Error())
	return errors.TruncateUpstreamMessage(scrubbed, errors.MaxRawErrorCauseBytes)
}

func buildHTTPRawError(
	status int,
	header http.Header,
	bodyBuf []byte,
	readTruncated bool,
	readErr error,
) *errors.UpstreamRawError {
	raw := &errors.UpstreamRawError{
		HTTPStatus:  intPtr(status),
		ContentType: extractContentType(header),
		RetryAfter:  extractRetryAfter(header),
		RequestID:   extractRequestID(header),
	}
	if readErr != nil {
		raw.Cause = scrubAndBoundCause(readErr)
		return raw
	}
	if len(bodyBuf) > 0 {
		body, trunc := boundRawBodyBytes(bodyBuf, errors.MaxRawErrorBodyBytes, readTruncated)
		raw.Body = body
		raw.Truncated = trunc
		raw.JSON = decodeRawJSON(body, trunc)
	}
	return raw
}

func enrichNonSSERawError(err error, header http.Header) {
	me, ok := errors.AsModelError(err)
	if !ok || me == nil || header == nil {
		return
	}
	if me.Raw == nil {
		me.Raw = &errors.UpstreamRawError{}
	}
	if ct := extractContentType(header); ct != "" {
		me.Raw.ContentType = ct
	}
	if ra := extractRetryAfter(header); ra != "" {
		me.Raw.RetryAfter = ra
	}
	if reqID := extractRequestID(header); reqID != "" {
		me.Raw.RequestID = reqID
	}
}

func enrichSSEModelError(
	err error,
	resp *http.Response,
	rawData string,
	hasFrame bool,
	fallbackJSON any,
) {
	me, ok := errors.AsModelError(err)
	if !ok || me == nil {
		return
	}
	status := sseHTTPStatus(resp)
	var header http.Header
	if resp != nil {
		header = resp.Header
	}
	ct := extractContentType(header)
	reqID := extractRequestID(header)

	if me.Raw == nil {
		me.Raw = &errors.UpstreamRawError{}
	}
	if me.Raw.HTTPStatus == nil {
		me.Raw.HTTPStatus = intPtr(status)
	}
	if me.Raw.ContentType == "" {
		me.Raw.ContentType = ct
	}
	if me.Raw.RequestID == "" {
		me.Raw.RequestID = reqID
	}
	if hasFrame {
		body, trunc := boundRawBodyString(rawData, errors.MaxRawErrorBodyBytes)
		if body != "" {
			me.Raw.Body = body
			me.Raw.Truncated = trunc
		}
		if trunc {
			me.Raw.JSON = nil
		} else if decoded := decodeRawJSON(body, trunc); decoded != nil {
			me.Raw.JSON = decoded
		} else if me.Raw.JSON == nil && fallbackJSON != nil {
			me.Raw.JSON = util.DeepCloneJSON(fallbackJSON)
		}
	}
}
