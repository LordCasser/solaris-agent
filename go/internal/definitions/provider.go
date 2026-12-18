package definitions

import (
	"encoding/json"
	"math"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// MaxStreamBytes is the declared per-model transport byte ceiling (64 MiB).
	MaxStreamBytes uint64 = 64 * 1024 * 1024
)

var (
	providerKeys = []string{
		"id",
		"type",
		"baseUrl",
		"endpoint",
		"auth",
		"models",
		"outputLimitField",
	}
	endpointKeys = []string{"url", "query", "headers"}
	authKeys     = []string{"scheme", "credentialRef", "header"}
	modelKeys    = []string{
		"id",
		"wireModelId",
		"contextTokens",
		"maxOutputTokens",
		"streamByteLimit",
		"reasoningEfforts",
		"inputModalities",
		"thinkingBudgets",
		"type",
		"auth",
		"baseUrl",
		"endpoint",
		"outputLimitField",
	}
	// ModelTransportOverrideKeys are the 5 per-model transport override keys stripped on effective resolution.
	ModelTransportOverrideKeys = []string{
		"type",
		"auth",
		"baseUrl",
		"endpoint",
		"outputLimitField",
	}
	// ProviderTypes is the closed list of built-in wire protocol adapter types.
	ProviderTypes = []string{
		"chat-completions",
		"openai-responses",
		"anthropic-messages",
	}
	reservedHeaders = []string{
		"authorization",
		"content-type",
		"accept",
		"host",
		"content-length",
		"transfer-encoding",
		"connection",
		"proxy-connection",
		"proxy-authorization",
		"keep-alive",
		"te",
		"trailer",
		"upgrade",
		"expect",
	}
	thinkingEffortKeys = []string{"minimal", "low", "medium", "high", "xhigh", "max"}
	inputModalities    = []string{"text", "image"}
	authSchemes        = []string{"bearer", "x-api-key"}
	chatLimitFields    = []string{"max_tokens", "max_completion_tokens"}
)

// SplitModel splits a catalog model key `<providerId>/<modelId>` on the first slash.
// Both parts must be non-empty (`modelId` itself may contain additional slashes).
func SplitModel(model string) (providerID, modelID string, ok bool) {
	p, m, found := strings.Cut(model, "/")
	if !found || p == "" || m == "" {
		return "", "", false
	}
	return p, m, true
}

// DefaultOutputLimitField returns the default wire output token limit key for a provider protocol type.
func DefaultOutputLimitField(kind string) string {
	switch kind {
	case "openai-responses":
		return "max_output_tokens"
	case "anthropic-messages":
		return "max_tokens"
	default:
		return "max_completion_tokens"
	}
}

func isValidOutputLimitField(kind, field string) bool {
	switch kind {
	case "chat-completions":
		return slices.Contains(chatLimitFields, field)
	case "openai-responses":
		return field == "max_output_tokens"
	case "anthropic-messages":
		return field == "max_tokens"
	default:
		return false
	}
}

// StripModelTransportOverrides returns an independent copy of entry with the 5 per-model
// transport override keys (`type`, `auth`, `baseUrl`, `endpoint`, `outputLimitField`) removed.
func StripModelTransportOverrides(entry map[string]any) map[string]any {
	if entry == nil {
		return nil
	}
	out := make(map[string]any, len(entry))
	for k, v := range entry {
		if !slices.Contains(ModelTransportOverrideKeys, k) {
			out[k] = util.DeepCloneJSON(v)
		}
	}
	return out
}

// ResolveEffectiveProvider deterministically and idempotently resolves the effective provider
// transport configuration for entry within logical provider.
// Defensive on partial/synthetic inputs (never panics on nil or non-object subfields).
func ResolveEffectiveProvider(provider, entry map[string]any) map[string]any {
	out := make(map[string]any, 8)
	if provider != nil {
		if id, ok := provider["id"]; ok && id != nil {
			out["id"] = util.DeepCloneJSON(id)
		}
	}

	providerType := "chat-completions"
	if s, ok := stringField(provider, "type"); ok {
		providerType = s
	}
	effectiveType := providerType
	if s, ok := stringField(entry, "type"); ok {
		effectiveType = s
	}
	out["type"] = effectiveType

	if entryLF, ok := stringField(entry, "outputLimitField"); ok {
		out["outputLimitField"] = entryLF
	} else if effectiveType == providerType {
		if provLF, ok := stringField(provider, "outputLimitField"); ok {
			out["outputLimitField"] = provLF
		}
	}

	if authObj, ok := mapField(entry, "auth"); ok {
		out["auth"] = util.DeepCloneJSON(authObj)
	} else if authObj, ok := mapField(provider, "auth"); ok {
		out["auth"] = util.DeepCloneJSON(authObj)
	}

	provEP, _ := mapField(provider, "endpoint")
	entryEP, _ := mapField(entry, "endpoint")

	var effectiveQuery map[string]any
	if q, ok := mapField(entryEP, "query"); ok {
		effectiveQuery = util.DeepCloneJSON(q).(map[string]any)
	} else if q, ok := mapField(provEP, "query"); ok {
		effectiveQuery = util.DeepCloneJSON(q).(map[string]any)
	}

	var effectiveHeaders map[string]any
	if h, ok := mapField(entryEP, "headers"); ok {
		effectiveHeaders = util.DeepCloneJSON(h).(map[string]any)
	} else if h, ok := mapField(provEP, "headers"); ok {
		effectiveHeaders = util.DeepCloneJSON(h).(map[string]any)
	}

	entryBaseURL, hasEntryBaseURL := stringField(entry, "baseUrl")
	entryEPURL, hasEntryEPURL := stringField(entryEP, "url")
	provBaseURL, hasProvBaseURL := stringField(provider, "baseUrl")
	provEPURL, hasProvEPURL := stringField(provEP, "url")

	buildEP := func(urlStr string, includeURL bool) map[string]any {
		ep := make(map[string]any, 3)
		if includeURL {
			ep["url"] = urlStr
		}
		if effectiveQuery != nil {
			ep["query"] = effectiveQuery
		}
		if effectiveHeaders != nil {
			ep["headers"] = effectiveHeaders
		}
		return ep
	}

	switch {
	case hasEntryBaseURL:
		out["baseUrl"] = entryBaseURL
		if ep := buildEP("", false); len(ep) > 0 {
			out["endpoint"] = ep
		}
	case hasEntryEPURL:
		out["endpoint"] = buildEP(entryEPURL, true)
	case hasProvEPURL:
		out["endpoint"] = buildEP(provEPURL, true)
	default:
		if hasProvBaseURL {
			out["baseUrl"] = provBaseURL
		}
		if ep := buildEP("", false); len(ep) > 0 {
			out["endpoint"] = ep
		}
	}

	if provider != nil {
		if rawModels, ok := provider["models"].([]any); ok {
			stripped := make([]any, len(rawModels))
			for i, item := range rawModels {
				if m, ok := item.(map[string]any); ok {
					stripped[i] = StripModelTransportOverrides(m)
				} else {
					stripped[i] = util.DeepCloneJSON(item)
				}
			}
			out["models"] = stripped
		} else if rawModels, ok := provider["models"].([]map[string]any); ok {
			stripped := make([]any, len(rawModels))
			for i, item := range rawModels {
				stripped[i] = StripModelTransportOverrides(item)
			}
			out["models"] = stripped
		}
	}

	return out
}

// ModelBindingHash computes the canonical SHA-256 binding fingerprint over model key,
// stripped capability entry (defaulting wireModelId to entry.id), effective address,
// query, lowercased headers, effective protocol type, outputLimitField, and auth metadata.
func ModelBindingHash(model string, provider, entry map[string]any) (string, error) {
	eff := ResolveEffectiveProvider(provider, entry)
	selectedEntry := StripModelTransportOverrides(entry)
	if selectedEntry == nil {
		selectedEntry = map[string]any{}
	}
	if _, hasWire := selectedEntry["wireModelId"]; !hasWire {
		if id, ok := stringField(entry, "id"); ok {
			selectedEntry["wireModelId"] = id
		}
	}

	ep, _ := mapField(eff, "endpoint")
	var address map[string]any
	if u, ok := stringField(ep, "url"); ok {
		address = map[string]any{"url": u}
	} else {
		var base any
		if b, ok := stringField(eff, "baseUrl"); ok {
			base = b
		}
		address = map[string]any{"baseUrl": base}
	}

	query := map[string]any{}
	if q, ok := mapField(ep, "query"); ok {
		query = q
	}

	headers := map[string]any{}
	if h, ok := mapField(ep, "headers"); ok {
		for name, val := range h {
			headers[strings.ToLower(name)] = val
		}
	}

	authMap, _ := mapField(eff, "auth")
	scheme := "bearer"
	if s, ok := stringField(authMap, "scheme"); ok {
		scheme = s
	}
	header := "authorization"
	if scheme != "bearer" {
		if h, ok := stringField(authMap, "header"); ok {
			header = strings.ToLower(h)
		} else {
			header = "x-api-key"
		}
	}
	var credRef any
	if c, ok := stringField(authMap, "credentialRef"); ok {
		credRef = c
	}

	kind := "chat-completions"
	if k, ok := stringField(eff, "type"); ok {
		kind = k
	}
	limitField := DefaultOutputLimitField(kind)
	if lf, ok := stringField(eff, "outputLimitField"); ok {
		limitField = lf
	}

	descriptor := map[string]any{
		"model":            model,
		"entry":            selectedEntry,
		"address":          address,
		"query":            query,
		"headers":          headers,
		"type":             kind,
		"outputLimitField": limitField,
		"auth": map[string]any{
			"scheme":        scheme,
			"header":        header,
			"credentialRef": credRef,
		},
	}
	canonical, err := util.CanonicalJSONBytes(descriptor)
	if err != nil {
		return "", err
	}
	return util.SHA256Hex(canonical), nil
}

// ValidateProvider strictly validates a provider declaration map and returns an independent deep clone.
func ValidateProvider(provider map[string]any) (map[string]any, error) {
	if provider == nil {
		return nil, errors.NewService("invalid-provider", 400, "", nil)
	}
	if err := util.OnlyKeys(provider, providerKeys, "invalid-provider"); err != nil {
		return nil, err
	}
	id, _ := provider["id"].(string)
	if id == "" || strings.Contains(id, "/") {
		return nil, errors.NewService("invalid-provider-id", 400, "", nil)
	}

	kind := "chat-completions"
	if rawType, exists := provider["type"]; exists {
		s, ok := rawType.(string)
		if !ok || !slices.Contains(ProviderTypes, s) {
			return nil, errors.NewService("unsupported-provider", 400, "", nil)
		}
		kind = s
	}

	var endpoint map[string]any
	if rawEP, exists := provider["endpoint"]; exists {
		ep, ok := rawEP.(map[string]any)
		if !ok || ep == nil {
			return nil, errors.NewService("invalid-endpoint", 400, "", nil)
		}
		if err := util.OnlyKeys(ep, endpointKeys, "invalid-endpoint"); err != nil {
			return nil, err
		}
		endpoint = ep
	}

	rawBaseURL, hasBaseURL := provider["baseUrl"]
	var rawEPURL any
	var hasEPURL bool
	if endpoint != nil {
		rawEPURL, hasEPURL = endpoint["url"]
	}
	switch {
	case hasBaseURL && !hasEPURL:
		if err := validateHTTPURL(rawBaseURL); err != nil {
			return nil, err
		}
	case !hasBaseURL && hasEPURL:
		if err := validateHTTPURL(rawEPURL); err != nil {
			return nil, err
		}
	default:
		return nil, invalidProviderURL()
	}

	authHeader, err := validateAuth(provider["auth"])
	if err != nil {
		return nil, err
	}
	if endpoint != nil {
		if err := validateEndpointOptions(endpoint, authHeader); err != nil {
			return nil, err
		}
	}

	if rawLF, exists := provider["outputLimitField"]; exists {
		lf, ok := rawLF.(string)
		if !ok || !isValidOutputLimitField(kind, lf) {
			return nil, errors.NewService("invalid-output-limit-field", 400, "", nil)
		}
	}

	if err := validateModels(provider["models"], kind, authHeader, endpoint); err != nil {
		return nil, err
	}

	cloned, _ := util.DeepCloneJSON(provider).(map[string]any)
	return cloned, nil
}

// LookupCatalogModel looks up (provider, modelEntry) from a validated provider catalog by `<providerId>/<modelId>`.
func LookupCatalogModel(providers map[string]map[string]any, modelKey string) (map[string]any, map[string]any, error) {
	providerID, modelID, ok := SplitModel(modelKey)
	if !ok {
		return nil, nil, errors.NewService("invalid-model", 400, "", nil)
	}
	provider, exists := providers[providerID]
	if !exists || provider == nil {
		return nil, nil, errors.NewService("unknown-provider", 400, "", map[string]any{"provider": providerID})
	}
	models, ok := extractModelsSlice(provider["models"])
	if !ok {
		return nil, nil, errors.NewService("invalid-model", 400, "", nil)
	}
	for _, entry := range models {
		if entry != nil && entry["id"] == modelID {
			return provider, entry, nil
		}
	}
	return nil, nil, errors.NewService("invalid-model", 400, "", map[string]any{"model": modelKey})
}

func validateAuth(raw any) (string, error) {
	invalidAuth := func() error { return errors.NewService("invalid-auth", 400, "", nil) }
	auth, ok := raw.(map[string]any)
	if !ok || auth == nil {
		return "", invalidAuth()
	}
	if err := util.OnlyKeys(auth, authKeys, "invalid-auth"); err != nil {
		return "", err
	}
	scheme, _ := auth["scheme"].(string)
	credRef, _ := auth["credentialRef"].(string)
	if !slices.Contains(authSchemes, scheme) || credRef == "" {
		return "", invalidAuth()
	}
	rawHeader, hasHeader := auth["header"]
	if !hasHeader {
		return "", nil
	}
	hdr, ok := rawHeader.(string)
	if !ok || !isValidRFC7230HeaderName(hdr) {
		return "", invalidAuth()
	}
	lower := strings.ToLower(hdr)
	if scheme != "x-api-key" || slices.Contains(reservedHeaders, lower) || lower == "cookie" || lower == "set-cookie" {
		return "", invalidAuth()
	}
	return lower, nil
}

func validateEndpointOptions(endpoint map[string]any, authHeader string) error {
	invalidEP := func() error { return errors.NewService("invalid-endpoint", 400, "", nil) }
	if rawQuery, exists := endpoint["query"]; exists {
		query, ok := rawQuery.(map[string]any)
		if !ok || query == nil {
			// Also allow map[string]string from direct Go construction.
			if qs, ok := rawQuery.(map[string]string); ok && qs != nil {
				for k := range qs {
					if k == "" {
						return invalidEP()
					}
				}
			} else {
				return invalidEP()
			}
		} else {
			for k, v := range query {
				if k == "" {
					return invalidEP()
				}
				if _, isStr := v.(string); !isStr {
					return invalidEP()
				}
			}
		}
	}
	if rawHeaders, exists := endpoint["headers"]; exists {
		checkHeaderMap := func(iter func(yield func(string, any) bool)) error {
			seen := make(map[string]struct{})
			var failed bool
			iter(func(name string, val any) bool {
				if !isValidRFC7230HeaderName(name) {
					failed = true
					return false
				}
				lower := strings.ToLower(name)
				if slices.Contains(reservedHeaders, lower) || lower == "x-api-key" || (authHeader != "" && lower == authHeader) {
					failed = true
					return false
				}
				if _, dup := seen[lower]; dup {
					failed = true
					return false
				}
				seen[lower] = struct{}{}
				s, isStr := val.(string)
				if !isStr || !isValidHeaderValue(s) {
					failed = true
					return false
				}
				return true
			})
			if failed {
				return invalidEP()
			}
			return nil
		}
		switch h := rawHeaders.(type) {
		case map[string]any:
			if h == nil {
				return invalidEP()
			}
			if err := checkHeaderMap(func(yield func(string, any) bool) {
				for k, v := range h {
					if !yield(k, v) {
						return
					}
				}
			}); err != nil {
				return err
			}
		case map[string]string:
			if h == nil {
				return invalidEP()
			}
			if err := checkHeaderMap(func(yield func(string, any) bool) {
				for k, v := range h {
					if !yield(k, v) {
						return
					}
				}
			}); err != nil {
				return err
			}
		default:
			return invalidEP()
		}
	}
	return nil
}

// Pure RFC 7230 §3.2.6 header field-name (`1*tchar`) validator — zero net/http dependency.
func isValidRFC7230HeaderName(name string) bool {
	if len(name) == 0 || len(name) > 32_767 {
		return false
	}
	for i := range len(name) {
		b := name[i]
		if (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') {
			continue
		}
		switch b {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		default:
			return false
		}
	}
	return true
}

func isValidHeaderValue(value string) bool {
	if len(value) == 0 || value[0] == ' ' || value[len(value)-1] == ' ' {
		return false
	}
	for i := range len(value) {
		b := value[i]
		if b < ' ' || b > '~' {
			return false
		}
	}
	return true
}

func validateModels(raw any, providerKind, providerAuthHeader string, providerEndpoint map[string]any) error {
	entries, ok := extractModelsSlice(raw)
	if !ok || len(entries) == 0 {
		return errors.NewService("invalid-models", 400, "", nil)
	}
	seenIDs := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry == nil {
			return errors.NewService("invalid-models", 400, "", nil)
		}
		id, _ := entry["id"].(string)
		if id == "" {
			return errors.NewService("invalid-models", 400, "", nil)
		}
		if _, dup := seenIDs[id]; dup {
			return errors.NewService("invalid-models", 400, "", nil)
		}
		seenIDs[id] = struct{}{}

		if err := util.OnlyKeys(entry, modelKeys, "invalid-model"); err != nil {
			return err
		}
		if wire, exists := entry["wireModelId"]; exists {
			s, ok := wire.(string)
			if !ok || s == "" {
				return errors.NewService("invalid-model", 400, "", nil)
			}
		}
		if err := requirePositiveConfigInt(entry["contextTokens"], "invalid-model"); err != nil {
			return err
		}
		if err := requirePositiveConfigInt(entry["maxOutputTokens"], "invalid-model"); err != nil {
			return err
		}
		if rawLimit, exists := entry["streamByteLimit"]; exists {
			n, ok := configInteger(rawLimit)
			if !ok || n < 1 || n > MaxStreamBytes {
				return errors.NewService("invalid-model", 400, "", nil)
			}
		}
		if rawEfforts, exists := entry["reasoningEfforts"]; exists {
			list, ok := extractStringSlice(rawEfforts)
			if !ok || len(list) == 0 {
				return errors.NewService("invalid-model", 400, "", nil)
			}
			seenEff := make(map[string]struct{}, len(list))
			for _, eff := range list {
				if !IsReasoningEffort(eff) {
					return errors.NewService("invalid-model", 400, "", nil)
				}
				if _, dup := seenEff[eff]; dup {
					return errors.NewService("invalid-model", 400, "", nil)
				}
				seenEff[eff] = struct{}{}
			}
		}
		if rawMods, exists := entry["inputModalities"]; exists {
			list, ok := extractStringSlice(rawMods)
			if !ok || len(list) == 0 {
				return errors.NewService("invalid-model", 400, "", nil)
			}
			seenMod := make(map[string]struct{}, len(list))
			for _, m := range list {
				if !slices.Contains(inputModalities, m) {
					return errors.NewService("invalid-model", 400, "", nil)
				}
				if _, dup := seenMod[m]; dup {
					return errors.NewService("invalid-model", 400, "", nil)
				}
				seenMod[m] = struct{}{}
			}
			if _, hasText := seenMod["text"]; !hasText {
				return errors.NewService("invalid-model", 400, "", nil)
			}
		}
		if rawBudgets, exists := entry["thinkingBudgets"]; exists {
			budgets, ok := rawBudgets.(map[string]any)
			if !ok || budgets == nil {
				return errors.NewService("invalid-model", 400, "", nil)
			}
			for k, v := range budgets {
				if !slices.Contains(thinkingEffortKeys, k) {
					return errors.NewService("invalid-model", 400, "", nil)
				}
				n, ok := configInteger(v)
				if !ok || n < 1024 {
					return errors.NewService("invalid-model", 400, "", nil)
				}
			}
		}

		// Step 3: optional per-model protocol type override (explicit null rejected).
		effectiveKind := providerKind
		if rawType, exists := entry["type"]; exists {
			s, ok := rawType.(string)
			if !ok || !slices.Contains(ProviderTypes, s) {
				return errors.NewService("unsupported-provider", 400, "", nil)
			}
			effectiveKind = s
		}

		// Step 4: optional per-model whole-object auth override (explicit null rejected).
		effectiveAuthHeader := providerAuthHeader
		if rawAuth, exists := entry["auth"]; exists {
			hdr, err := validateAuth(rawAuth)
			if err != nil {
				return err
			}
			effectiveAuthHeader = hdr
		}

		// Step 5: optional per-model endpoint shape (explicit null rejected; empty {} allowed).
		var entryEP map[string]any
		if rawEP, exists := entry["endpoint"]; exists {
			ep, ok := rawEP.(map[string]any)
			if !ok || ep == nil {
				return errors.NewService("invalid-endpoint", 400, "", nil)
			}
			if err := util.OnlyKeys(ep, endpointKeys, "invalid-endpoint"); err != nil {
				return err
			}
			entryEP = ep
		}

		// Step 6: optional per-model baseUrl / endpoint.url (mutually exclusive; explicit null rejected).
		rawEntryBaseURL, hasEntryBaseURL := entry["baseUrl"]
		var rawEntryEPURL any
		var hasEntryEPURL bool
		if entryEP != nil {
			rawEntryEPURL, hasEntryEPURL = entryEP["url"]
		}
		switch {
		case hasEntryBaseURL && hasEntryEPURL:
			return invalidProviderURL()
		case hasEntryBaseURL:
			if err := validateHTTPURL(rawEntryBaseURL); err != nil {
				return err
			}
		case hasEntryEPURL:
			if err := validateHTTPURL(rawEntryEPURL); err != nil {
				return err
			}
		}

		// Step 7: per-model endpoint.query / endpoint.headers syntax & managed headers only.
		if entryEP != nil {
			if err := validateEndpointOptions(entryEP, ""); err != nil {
				return err
			}
		}

		// Step 8: optional per-model outputLimitField validated against effectiveKind (explicit null rejected).
		if rawLF, exists := entry["outputLimitField"]; exists {
			lf, ok := rawLF.(string)
			if !ok || !isValidOutputLimitField(effectiveKind, lf) {
				return errors.NewService("invalid-output-limit-field", 400, "", nil)
			}
		}

		// Step 9: cross-layer conflict check on resolved (effectiveAuthHeader, effectiveHeaders).
		if effectiveAuthHeader != "" {
			var effHeaders any
			if entryEP != nil {
				if h, ok := entryEP["headers"]; ok {
					effHeaders = h
				}
			}
			if effHeaders == nil && providerEndpoint != nil {
				if h, ok := providerEndpoint["headers"]; ok {
					effHeaders = h
				}
			}
			if hasHeaderIgnoreCase(effHeaders, effectiveAuthHeader) {
				return errors.NewService("invalid-endpoint", 400, "", nil)
			}
		}
	}
	return nil
}

func hasHeaderIgnoreCase(raw any, lowerTarget string) bool {
	switch h := raw.(type) {
	case map[string]any:
		for k := range h {
			if strings.EqualFold(k, lowerTarget) {
				return true
			}
		}
	case map[string]string:
		for k := range h {
			if strings.EqualFold(k, lowerTarget) {
				return true
			}
		}
	}
	return false
}

func invalidProviderURL() error {
	return errors.NewService("invalid-provider-url", 400, "", nil)
}

func validateHTTPURL(value any) error {
	raw, ok := value.(string)
	if !ok || raw == "" {
		return invalidProviderURL()
	}
	for _, r := range raw {
		if r <= 0x20 || r == '\\' || (r >= 0x7f && r <= 0x9f) || r == 0xa0 || (r >= 0x200b && r <= 0x200e) || r == 0xfeff {
			return invalidProviderURL()
		}
	}
	if strings.ContainsAny(raw, "?#") || hasIllegalPercentEscape(raw) {
		return invalidProviderURL()
	}
	authority, ok := extractRawAuthority(raw)
	if !ok || authority == "" || strings.Contains(authority, "@") {
		return invalidProviderURL()
	}
	u, err := url.Parse(raw)
	if err != nil {
		return invalidProviderURL()
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return invalidProviderURL()
	}
	hostname := u.Hostname()
	if hostname == "" {
		return invalidProviderURL()
	}
	if strings.HasPrefix(u.Host, "[") {
		if _, err := netip.ParseAddr(hostname); err != nil {
			return invalidProviderURL()
		}
	}
	if port := u.Port(); port != "" {
		p, err := strconv.ParseUint(port, 10, 16)
		if err != nil || p > 65535 {
			return invalidProviderURL()
		}
	}
	return nil
}

func hasIllegalPercentEscape(raw string) bool {
	for i := 0; i < len(raw); {
		if raw[i] != '%' {
			i++
			continue
		}
		if i+2 >= len(raw) || !isASCIIHexDigit(raw[i+1]) || !isASCIIHexDigit(raw[i+2]) {
			return true
		}
		i += 3
	}
	return false
}

func isASCIIHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func extractRawAuthority(raw string) (string, bool) {
	scheme, rest, found := strings.Cut(raw, "://")
	if !found || scheme == "" {
		return "", false
	}
	first := scheme[0]
	if !((first >= 'A' && first <= 'Z') || (first >= 'a' && first <= 'z')) {
		return "", false
	}
	for i := 1; i < len(scheme); i++ {
		b := scheme[i]
		if !((b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '+' || b == '-' || b == '.') {
			return "", false
		}
	}
	if idx := strings.IndexAny(rest, "/?#"); idx >= 0 {
		return rest[:idx], true
	}
	return rest, true
}

func configInteger(v any) (uint64, bool) {
	switch x := v.(type) {
	case int:
		if x < 0 || uint64(x) > util.MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case int8:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int16:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int32:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int64:
		if x < 0 || uint64(x) > util.MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case uint:
		if uint64(x) > util.MaxSafeInt {
			return 0, false
		}
		return uint64(x), true
	case uint8:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint64:
		if x > util.MaxSafeInt {
			return 0, false
		}
		return x, true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 || x != math.Trunc(x) || x > float64(util.MaxSafeInt) {
			return 0, false
		}
		return uint64(x), true
	case json.Number:
		// Declarative config integers reject float spellings ("8192.0", "8192e0").
		u, err := strconv.ParseUint(string(x), 10, 64)
		if err != nil || u > util.MaxSafeInt {
			return 0, false
		}
		return u, true
	default:
		return 0, false
	}
}

func requirePositiveConfigInt(v any, code string) error {
	n, ok := configInteger(v)
	if !ok || n < 1 {
		return errors.NewService(code, 400, "", nil)
	}
	return nil
}

func stringField(m map[string]any, key string) (string, bool) {
	if m == nil {
		return "", false
	}
	s, ok := m[key].(string)
	return s, ok
}

func mapField(m map[string]any, key string) (map[string]any, bool) {
	if m == nil {
		return nil, false
	}
	switch v := m[key].(type) {
	case map[string]any:
		if v == nil {
			return nil, false
		}
		return v, true
	case map[string]string:
		if v == nil {
			return nil, false
		}
		out := make(map[string]any, len(v))
		for k, val := range v {
			out[k] = val
		}
		return out, true
	default:
		return nil, false
	}
}

func extractModelsSlice(raw any) ([]map[string]any, bool) {
	switch list := raw.(type) {
	case []any:
		out := make([]map[string]any, len(list))
		for i, item := range list {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, false
			}
			out[i] = m
		}
		return out, true
	case []map[string]any:
		return list, true
	default:
		return nil, false
	}
}

func extractStringSlice(raw any) ([]string, bool) {
	switch list := raw.(type) {
	case []string:
		return list, true
	case []any:
		out := make([]string, len(list))
		for i, item := range list {
			s, ok := item.(string)
			if !ok {
				return nil, false
			}
			out[i] = s
		}
		return out, true
	default:
		return nil, false
	}
}
