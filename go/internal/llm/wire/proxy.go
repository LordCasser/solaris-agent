package wire

import (
	stderrors "errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// ProxyMode selects outbound HTTP(S) proxy behavior for DefaultProtocol and BuildHTTPClient.
type ProxyMode string

const (
	// ProxyNone connects directly, ignoring proxy environment variables and OS system proxies (default).
	ProxyNone ProxyMode = "none"
	// ProxyEnv resolves http_proxy/HTTP_PROXY, https_proxy/HTTPS_PROXY, all_proxy/ALL_PROXY,
	// and no_proxy/NO_PROXY per request with fail-closed validation (no OS proxy fallback).
	ProxyEnv ProxyMode = "env"
	// ProxyCustom uses explicit HTTP/HTTPS proxy URL(s) and validated NoProxy bypass rules.
	ProxyCustom ProxyMode = "custom"
)

// ErrInvalidEnvProxy is a prose-free sentinel returned when an environment proxy variable
// uses an unsupported scheme (e.g. socks5://) or malformed syntax (never leaks env values).
var ErrInvalidEnvProxy = stderrors.New("invalid-env-proxy")

// CustomProxyConfig holds explicit proxy routing settings for ProxyCustom mode.
// URL is mutually exclusive with HTTPProxy / HTTPSProxy.
type CustomProxyConfig struct {
	URL        string
	HTTPProxy  string
	HTTPSProxy string
	NoProxy    []string
}

// String formats CustomProxyConfig with all proxy URL userinfo redacted to "***".
func (c CustomProxyConfig) String() string {
	return fmt.Sprintf(
		"CustomProxyConfig{URL:%q, HTTPProxy:%q, HTTPSProxy:%q, NoProxy:%q}",
		RedactProxyURL(c.URL),
		RedactProxyURL(c.HTTPProxy),
		RedactProxyURL(c.HTTPSProxy),
		c.NoProxy,
	)
}

// GoString formats CustomProxyConfig for %#v with all proxy URL userinfo redacted to "***".
func (c CustomProxyConfig) GoString() string {
	return c.String()
}

// ProxyConfig configures outbound HTTP(S) transport proxying.
// Zero value behaves identically to ProxyNone.
type ProxyConfig struct {
	Mode   ProxyMode
	Custom CustomProxyConfig
}

// String formats ProxyConfig with all proxy URL userinfo redacted to "***".
func (p ProxyConfig) String() string {
	mode := p.Mode
	if mode == "" {
		mode = ProxyNone
	}
	if mode == ProxyCustom {
		return fmt.Sprintf("ProxyConfig{Mode:%q, Custom:%s}", mode, p.Custom.String())
	}
	return fmt.Sprintf("ProxyConfig{Mode:%q}", mode)
}

// GoString formats ProxyConfig for %#v with all proxy URL userinfo redacted to "***".
func (p ProxyConfig) GoString() string {
	return p.String()
}

// RedactProxyURL replaces any userinfo component in raw with "***" so proxy credentials
// never appear in formatted logs, debug strings, or diagnostics.
func RedactProxyURL(raw string) string {
	if raw == "" {
		return ""
	}
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		authEnd := strings.IndexAny(rest, "/?#")
		if authEnd < 0 {
			authEnd = len(rest)
		}
		authority := rest[:authEnd]
		suffix := rest[authEnd:]
		if at := strings.LastIndexByte(authority, '@'); at >= 0 {
			return scheme + "://***@" + authority[at+1:] + suffix
		}
		return raw
	}
	authEnd := strings.IndexAny(raw, "/?#")
	if authEnd < 0 {
		authEnd = len(raw)
	}
	authority := raw[:authEnd]
	suffix := raw[authEnd:]
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		return "***@" + authority[at+1:] + suffix
	}
	return raw
}

func invalidProxy(field string) *errors.ServiceError {
	return errors.NewService("invalid-proxy", 400, "", map[string]any{"field": field})
}

func hexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

func decodeStrictUserinfoComponent(raw string) (string, bool) {
	decoded := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		if raw[i] == '%' {
			if i+2 >= len(raw) {
				return "", false
			}
			hi, ok1 := hexNibble(raw[i+1])
			lo, ok2 := hexNibble(raw[i+2])
			if !ok1 || !ok2 {
				return "", false
			}
			decoded = append(decoded, (hi<<4)|lo)
			i += 3
		} else {
			decoded = append(decoded, raw[i])
			i++
		}
	}
	if !utf8.Valid(decoded) {
		return "", false
	}
	return string(decoded), true
}

func parseStrictUserinfo(rawUserinfo string) (*url.Userinfo, bool) {
	if rawUserinfo == "" || strings.IndexByte(rawUserinfo, '@') >= 0 {
		return nil, false
	}
	if rawUser, rawPass, hasColon := strings.Cut(rawUserinfo, ":"); hasColon {
		user, ok1 := decodeStrictUserinfoComponent(rawUser)
		pass, ok2 := decodeStrictUserinfoComponent(rawPass)
		if !ok1 || !ok2 {
			return nil, false
		}
		return url.UserPassword(user, pass), true
	}
	user, ok := decodeStrictUserinfoComponent(rawUserinfo)
	if !ok {
		return nil, false
	}
	return url.User(user), true
}

func parsePortStrict(s string) (int, bool) {
	if s == "" || !isAllASCIIDigits(s) {
		return 0, false
	}
	p, err := strconv.ParseUint(s, 10, 16)
	if err != nil || p < 1 || p > 65535 {
		return 0, false
	}
	return int(p), true
}

// ValidateProxyURL strictly validates a proxy URL string (`http://` or `https://` only,
// non-empty host, valid `%XX` or raw UTF-8 userinfo, empty or `/` raw path, no `?query`/`#fragment`,
// no whitespace/control/backslash characters, valid non-zero port if present).
func ValidateProxyURL(raw, field string) (*url.URL, error) {
	if raw == "" || !utf8.ValidString(raw) {
		return nil, invalidProxy(field)
	}
	for _, r := range raw {
		if r <= 0x20 || r == 0x7f || r == '\\' || unicode.IsSpace(r) || unicode.IsControl(r) {
			return nil, invalidProxy(field)
		}
	}
	var schemeLower, afterScheme string
	switch {
	case len(raw) >= 7 && strings.EqualFold(raw[:7], "http://"):
		schemeLower = "http"
		afterScheme = raw[7:]
	case len(raw) >= 8 && strings.EqualFold(raw[:8], "https://"):
		schemeLower = "https"
		afterScheme = raw[8:]
	default:
		return nil, invalidProxy(field)
	}
	if afterScheme == "" || afterScheme[0] == '/' {
		return nil, invalidProxy(field)
	}
	authEnd := strings.IndexAny(afterScheme, "/?#")
	if authEnd < 0 {
		authEnd = len(afterScheme)
	}
	rawAuthority := afterScheme[:authEnd]
	rawTail := afterScheme[authEnd:]
	// Check raw tail BEFORE url.Parse so dot-segments (/foo/.., /., /..) and ?/# are rejected.
	if rawTail != "" && rawTail != "/" {
		return nil, invalidProxy(field)
	}
	rawHostPort := rawAuthority
	var parsedUser *url.Userinfo
	if at := strings.LastIndexByte(rawAuthority, '@'); at >= 0 {
		rawUserinfo := rawAuthority[:at]
		uinfo, ok := parseStrictUserinfo(rawUserinfo)
		if !ok {
			return nil, invalidProxy(field)
		}
		parsedUser = uinfo
		rawHostPort = rawAuthority[at+1:]
	}
	if rawHostPort == "" {
		return nil, invalidProxy(field)
	}
	if strings.HasPrefix(rawHostPort, "[") {
		closeIdx := strings.IndexByte(rawHostPort, ']')
		if closeIdx <= 1 {
			return nil, invalidProxy(field)
		}
		ipStr := rawHostPort[1:closeIdx]
		addr, err := netip.ParseAddr(ipStr)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return nil, invalidProxy(field)
		}
		rest := rawHostPort[closeIdx+1:]
		if rest != "" {
			portStr, ok := strings.CutPrefix(rest, ":")
			if !ok {
				return nil, invalidProxy(field)
			}
			if _, ok := parsePortStrict(portStr); !ok {
				return nil, invalidProxy(field)
			}
		}
	} else {
		if strings.ContainsAny(rawHostPort, "[]") {
			return nil, invalidProxy(field)
		}
		if hostPart, portStr, hasColon := strings.Cut(rawHostPort, ":"); hasColon {
			if hostPart == "" || strings.Contains(portStr, ":") {
				return nil, invalidProxy(field)
			}
			if _, ok := parsePortStrict(portStr); !ok {
				return nil, invalidProxy(field)
			}
		}
	}

	parsed, err := url.Parse(schemeLower + "://" + rawHostPort + rawTail)
	if err != nil {
		return nil, invalidProxy(field)
	}
	parsed.User = parsedUser
	parsed.Scheme = schemeLower
	if parsed.Hostname() == "" {
		return nil, invalidProxy(field)
	}
	if port := parsed.Port(); port != "" {
		if _, ok := parsePortStrict(port); !ok {
			return nil, invalidProxy(field)
		}
	}
	if parsed.Path != "" && parsed.Path != "/" {
		return nil, invalidProxy(field)
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, invalidProxy(field)
	}
	return parsed, nil
}

// ==================== Unified `no_proxy` Rule Parser & Matcher ====================

type noProxyKind uint8

const (
	noProxyAny noProxyKind = iota + 1
	noProxyCIDR
	noProxyIP
	noProxyDomain
)

type noProxyRule struct {
	kind    noProxyKind
	prefix  netip.Prefix
	addr    netip.Addr
	suffix  string
	port    int // 0 means any port
	hasPort bool
}

func validDomainSuffix(s string) bool {
	if s == "" || strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") || strings.Contains(s, "..") {
		return false
	}
	for label := range strings.SplitSeq(s, ".") {
		if label == "" {
			return false
		}
		for i := range len(label) {
			b := label[i]
			if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-' || b == '_' {
				continue
			}
			return false
		}
	}
	return true
}

func parseNoProxyRule(entry string) (noProxyRule, bool) {
	if entry == "" {
		return noProxyRule{}, false
	}
	for i := range len(entry) {
		b := entry[i]
		if b <= 0x20 || b >= 0x7f || b == ',' {
			return noProxyRule{}, false
		}
	}
	if entry == "*" {
		return noProxyRule{kind: noProxyAny}, true
	}
	if strings.ContainsRune(entry, '*') {
		return noProxyRule{}, false
	}
	// CIDR: `<ip>/<prefix>` (also tolerates bracketed IPv6 `[::1]/128`).
	if ipPart, prefixPart, hasSlash := strings.Cut(entry, "/"); hasSlash {
		if strings.ContainsRune(prefixPart, '/') || !isAllASCIIDigits(prefixPart) {
			return noProxyRule{}, false
		}
		ipClean := ipPart
		if strings.HasPrefix(ipPart, "[") || strings.HasSuffix(ipPart, "]") {
			inner, ok1 := strings.CutPrefix(ipPart, "[")
			inner, ok2 := strings.CutSuffix(inner, "]")
			if !ok1 || !ok2 {
				return noProxyRule{}, false
			}
			ipClean = inner
		}
		addr, err := netip.ParseAddr(ipClean)
		if err != nil || addr.Zone() != "" {
			return noProxyRule{}, false
		}
		bits, err := strconv.Atoi(prefixPart)
		if err != nil || bits < 0 || bits > addr.BitLen() {
			return noProxyRule{}, false
		}
		return noProxyRule{
			kind:   noProxyCIDR,
			prefix: netip.PrefixFrom(addr, bits).Masked(),
		}, true
	}
	// Bracketed IPv6: `[::1]` or `[::1]:8080`.
	if strings.HasPrefix(entry, "[") {
		closeIdx := strings.IndexByte(entry, ']')
		if closeIdx < 0 {
			return noProxyRule{}, false
		}
		addr, err := netip.ParseAddr(entry[1:closeIdx])
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return noProxyRule{}, false
		}
		rest := entry[closeIdx+1:]
		var port int
		var hasPort bool
		if rest != "" {
			portStr, ok := strings.CutPrefix(rest, ":")
			if !ok {
				return noProxyRule{}, false
			}
			p, ok := parsePortStrict(portStr)
			if !ok {
				return noProxyRule{}, false
			}
			port = p
			hasPort = true
		}
		return noProxyRule{kind: noProxyIP, addr: addr, port: port, hasPort: hasPort}, true
	}
	if strings.ContainsAny(entry, "[]") {
		return noProxyRule{}, false
	}
	// Unbracketed IPv6 (>= 2 colons): NEVER misparse as host:port!
	if strings.Count(entry, ":") > 1 {
		addr, err := netip.ParseAddr(entry)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return noProxyRule{}, false
		}
		return noProxyRule{kind: noProxyIP, addr: addr}, true
	}
	// Optional single :port on hostname or IPv4.
	hostPart := entry
	var port int
	var hasPort bool
	if h, pStr, found := strings.Cut(entry, ":"); found {
		p, ok := parsePortStrict(pStr)
		if !ok {
			return noProxyRule{}, false
		}
		hostPart = h
		port = p
		hasPort = true
	}
	if hostPart == "" {
		return noProxyRule{}, false
	}
	if addr, err := netip.ParseAddr(hostPart); err == nil && addr.Is4() {
		return noProxyRule{kind: noProxyIP, addr: addr, port: port, hasPort: hasPort}, true
	}
	suffixRaw, hadDot := strings.CutPrefix(hostPart, ".")
	// Reject leading-dot IPv4 literals like `.127.0.0.1`.
	if hadDot {
		if addr, err := netip.ParseAddr(suffixRaw); err == nil && addr.Is4() {
			return noProxyRule{}, false
		}
	}
	if !validDomainSuffix(suffixRaw) {
		return noProxyRule{}, false
	}
	return noProxyRule{
		kind:    noProxyDomain,
		suffix:  strings.ToLower(suffixRaw),
		port:    port,
		hasPort: hasPort,
	}, true
}

func (r noProxyRule) matches(hostUnbracketed string, targetIP netip.Addr, hasIP bool, targetPort int) bool {
	switch r.kind {
	case noProxyAny:
		return true
	case noProxyCIDR:
		if !hasIP {
			return false
		}
		// Keep v4 vs v6 strict (never match v4 CIDR against v6 addr or vice versa).
		if r.prefix.Addr().Is4() != targetIP.Is4() {
			return false
		}
		return r.prefix.Contains(targetIP)
	case noProxyIP:
		if !hasIP || targetIP != r.addr {
			return false
		}
		return !r.hasPort || targetPort == r.port
	case noProxyDomain:
		// Domain suffix rules NEVER match IPv4/IPv6 literals.
		if hasIP {
			return false
		}
		if r.hasPort && targetPort != r.port {
			return false
		}
		hostLower := strings.ToLower(strings.TrimRight(hostUnbracketed, "."))
		if hostLower == r.suffix {
			return true
		}
		return len(hostLower) > len(r.suffix) &&
			strings.HasSuffix(hostLower, r.suffix) &&
			hostLower[len(hostLower)-len(r.suffix)-1] == '.'
	default:
		return false
	}
}

func parseTargetHost(host string) (unbracketed string, addr netip.Addr, hasIP bool) {
	unbracketed = host
	if inner, ok1 := strings.CutPrefix(host, "["); ok1 {
		if inner2, ok2 := strings.CutSuffix(inner, "]"); ok2 {
			unbracketed = inner2
		}
	}
	if parsed, err := netip.ParseAddr(unbracketed); err == nil && parsed.Zone() == "" {
		return unbracketed, parsed, true
	}
	return unbracketed, netip.Addr{}, false
}

func effectiveTargetPort(u *url.URL) int {
	if u == nil {
		return 0
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err == nil && n > 0 {
			return n
		}
	}
	switch strings.ToLower(u.Scheme) {
	case "http":
		return 80
	case "https":
		return 443
	default:
		return 0
	}
}

// MatchNoProxy evaluates unified cross-language `no_proxy` bypass rules against (host, port):
//   - `*` matches all domains AND IPv4/IPv6 literals
//   - Case-insensitive exact host or IP literal (including `[::1]` / `::1`)
//   - Optional `:port` matching against port (callers supply explicit port or 80/443 default)
//   - Domain suffix (`example.com` / `.example.com`) matching exact & subdomains (never IP literals)
//   - IPv4 and IPv6 CIDR ranges via `net/netip`
func MatchNoProxy(host string, port int, rules []string) bool {
	if host == "" || len(rules) == 0 {
		return false
	}
	unbracketed, targetIP, hasIP := parseTargetHost(host)
	for _, raw := range rules {
		rule, ok := parseNoProxyRule(raw)
		if !ok {
			continue
		}
		if rule.matches(unbracketed, targetIP, hasIP, port) {
			return true
		}
	}
	return false
}

type compiledCustomProxy struct {
	httpURL  *url.URL
	httpsURL *url.URL
	noProxy  []noProxyRule
}

func compileCustomProxy(cfg CustomProxyConfig) (*compiledCustomProxy, error) {
	hasURL := cfg.URL != ""
	hasSplit := cfg.HTTPProxy != "" || cfg.HTTPSProxy != ""
	if (hasURL && hasSplit) || (!hasURL && !hasSplit) {
		return nil, invalidProxy("proxy")
	}
	out := &compiledCustomProxy{}
	if hasURL {
		u, err := ValidateProxyURL(cfg.URL, "url")
		if err != nil {
			return nil, err
		}
		out.httpURL = u
		out.httpsURL = u
	} else {
		if cfg.HTTPProxy != "" {
			u, err := ValidateProxyURL(cfg.HTTPProxy, "http")
			if err != nil {
				return nil, err
			}
			out.httpURL = u
		}
		if cfg.HTTPSProxy != "" {
			u, err := ValidateProxyURL(cfg.HTTPSProxy, "https")
			if err != nil {
				return nil, err
			}
			out.httpsURL = u
		}
	}
	if len(cfg.NoProxy) > 0 {
		out.noProxy = make([]noProxyRule, 0, len(cfg.NoProxy))
		for _, raw := range cfg.NoProxy {
			rule, ok := parseNoProxyRule(raw)
			if !ok {
				return nil, invalidProxy("noProxy")
			}
			out.noProxy = append(out.noProxy, rule)
		}
	}
	return out, nil
}

func (c *compiledCustomProxy) resolve(target *url.URL) *url.URL {
	if target == nil {
		return nil
	}
	unbracketed, targetIP, hasIP := parseTargetHost(target.Hostname())
	port := effectiveTargetPort(target)
	for _, rule := range c.noProxy {
		if rule.matches(unbracketed, targetIP, hasIP, port) {
			return nil
		}
	}
	switch strings.ToLower(target.Scheme) {
	case "http":
		return c.httpURL
	case "https":
		return c.httpsURL
	default:
		return nil
	}
}

// ==================== Per-Request Environment Proxy Resolution ====================

func lookupNonEmptyEnv(names []string, lookup func(string) (string, bool)) (string, bool) {
	for _, name := range names {
		val, ok := lookup(name)
		if !ok {
			continue
		}
		trimmed := strings.Trim(val, " \t\r\n")
		if trimmed != "" {
			return trimmed, true
		}
	}
	return "", false
}

// ResolveEnvProxyWithLookup resolves standard proxy environment variables for target
// (`lowercase > uppercase`, whitespace-only = unset, scheme-less `host:port` -> `http://`,
// fail-closed ErrInvalidEnvProxy on malformed URLs or unsupported schemes like `socks5://`).
func ResolveEnvProxyWithLookup(target *url.URL, lookup func(string) (string, bool)) (*url.URL, error) {
	if target == nil {
		return nil, nil
	}
	if rawNoProxy, ok := lookupNonEmptyEnv([]string{"no_proxy", "NO_PROXY"}, lookup); ok {
		unbracketed, targetIP, hasIP := parseTargetHost(target.Hostname())
		port := effectiveTargetPort(target)
		for seg := range strings.SplitSeq(rawNoProxy, ",") {
			trimmed := strings.Trim(seg, " \t\r\n")
			if trimmed == "" {
				continue
			}
			if rule, ok := parseNoProxyRule(trimmed); ok && rule.matches(unbracketed, targetIP, hasIP, port) {
				return nil, nil
			}
		}
	}

	var names []string
	switch strings.ToLower(target.Scheme) {
	case "http":
		names = []string{"http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"}
	case "https":
		names = []string{"https_proxy", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"}
	default:
		return nil, nil
	}
	rawProxy, ok := lookupNonEmptyEnv(names, lookup)
	if !ok {
		return nil, nil
	}
	normalized := rawProxy
	if !strings.Contains(normalized, "://") {
		normalized = "http://" + normalized
	}
	u, err := ValidateProxyURL(normalized, "env")
	if err != nil {
		return nil, ErrInvalidEnvProxy
	}
	return u, nil
}

// ResolveEnvProxy resolves process proxy environment variables for target using os.LookupEnv.
func ResolveEnvProxy(target *url.URL) (*url.URL, error) {
	return ResolveEnvProxyWithLookup(target, os.LookupEnv)
}

// ==================== Pooled HTTP Client Builder ====================

func noAutoRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func cloneBaseTransport() *http.Transport {
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		return base.Clone()
	}
	return &http.Transport{}
}

var defaultDirectClientOnce = sync.OnceValue(func() *http.Client {
	tr := cloneBaseTransport()
	tr.Proxy = nil
	return &http.Client{
		Transport:     tr,
		CheckRedirect: noAutoRedirect,
	}
})

// DefaultDirectClient returns the shared lazy pooled direct *http.Client (ProxyNone,
// no auto-redirects, ignores proxy environment variables).
func DefaultDirectClient() *http.Client {
	return defaultDirectClientOnce()
}

func rejectNonZeroCustomProxy(c CustomProxyConfig) error {
	switch {
	case c.URL != "":
		return invalidProxy("url")
	case c.HTTPProxy != "":
		return invalidProxy("http")
	case c.HTTPSProxy != "":
		return invalidProxy("https")
	case len(c.NoProxy) > 0:
		return invalidProxy("noProxy")
	default:
		return nil
	}
}

// BuildHTTPClient eagerly validates cfg (returning 400 invalid-proxy on invalid custom settings
// or non-zero Custom fields in ProxyNone/ProxyEnv/empty modes) and builds a pooled *http.Client
// with redirects disabled:
//   - ProxyNone (or empty Mode): ignores all environment variables and OS proxies.
//   - ProxyEnv: resolves env vars per request and fails closed on unsupported schemes (e.g. socks5://).
//   - ProxyCustom: enforces validated HTTP/HTTPS proxy URLs and unified NoProxy bypass rules.
func BuildHTTPClient(cfg ProxyConfig) (*http.Client, error) {
	mode := cfg.Mode
	if mode == "" {
		mode = ProxyNone
	}
	switch mode {
	case ProxyNone:
		if err := rejectNonZeroCustomProxy(cfg.Custom); err != nil {
			return nil, err
		}
		tr := cloneBaseTransport()
		tr.Proxy = nil
		return &http.Client{
			Transport:     tr,
			CheckRedirect: noAutoRedirect,
		}, nil
	case ProxyEnv:
		if err := rejectNonZeroCustomProxy(cfg.Custom); err != nil {
			return nil, err
		}
		tr := cloneBaseTransport()
		tr.Proxy = func(r *http.Request) (*url.URL, error) {
			return ResolveEnvProxy(r.URL)
		}
		return &http.Client{
			Transport:     tr,
			CheckRedirect: noAutoRedirect,
		}, nil
	case ProxyCustom:
		compiled, err := compileCustomProxy(cfg.Custom)
		if err != nil {
			return nil, err
		}
		tr := cloneBaseTransport()
		tr.Proxy = func(r *http.Request) (*url.URL, error) {
			return compiled.resolve(r.URL), nil
		}
		return &http.Client{
			Transport:     tr,
			CheckRedirect: noAutoRedirect,
		}, nil
	default:
		return nil, invalidProxy("mode")
	}
}
