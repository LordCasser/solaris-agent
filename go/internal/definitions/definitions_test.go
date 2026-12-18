package definitions

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

func TestOverrideJSONOmitzeroRoundTrip(t *testing.T) {
	// Unspecified omits field with json:",omitzero".
	p1 := ConversationConfigurePatch{Model: "p/m"}
	raw1, err := json.Marshal(p1)
	if err != nil {
		t.Fatalf("marshal p1: %v", err)
	}
	if string(raw1) != `{"model":"p/m"}` {
		t.Fatalf("expected omitted zero overrides, got %s", raw1)
	}

	// Clear marshals as explicit null; Set marshals as concrete value.
	p2 := ConversationConfigurePatch{
		Effort:          Clear[string](),
		MaxOutputTokens: Set[uint64](4096),
	}
	raw2, err := json.Marshal(p2)
	if err != nil {
		t.Fatalf("marshal p2: %v", err)
	}
	if string(raw2) != `{"effort":null,"maxOutputTokens":4096}` {
		t.Fatalf("unexpected marshaled patch: %s", raw2)
	}

	var decoded ConversationConfigurePatch
	if err := json.Unmarshal(raw2, &decoded); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	if decoded.Model != "" || decoded.Effort.State() != OverrideClear {
		t.Fatalf("unexpected decoded patch: %+v", decoded)
	}
	if v, ok := decoded.MaxOutputTokens.Value(); !ok || v != 4096 {
		t.Fatalf("expected MaxOutputTokens=4096, got (%d, %v)", v, ok)
	}

	// MetadataOverride three-state checks.
	if !InheritMetadata().IsZero() || ClearMetadata().IsZero() || SetMetadata(map[string]any{"k": "v"}).IsZero() {
		t.Fatal("MetadataOverride IsZero mismatch")
	}
}

func TestProviderGoldenBindingHashAndValidation(t *testing.T) {
	entry := map[string]any{
		"id":              "org/Text",
		"contextTokens":   8192,
		"maxOutputTokens": 512,
	}
	explicitEntry := map[string]any{
		"maxOutputTokens": 512,
		"id":              "org/Text",
		"wireModelId":     "org/Text",
		"contextTokens":   8192,
	}
	implicit := map[string]any{
		"id":      "prov",
		"baseUrl": "https://example.test/v1",
		"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "key"},
		"endpoint": map[string]any{
			"query":   map[string]any{"region": "", "locale": "汉字"},
			"headers": map[string]any{"X-Tenant": "A", "X-Region": "West"},
		},
		"models": []any{entry},
	}
	explicit := map[string]any{
		"id":               "prov",
		"baseUrl":          "https://example.test/v1",
		"type":             "chat-completions",
		"outputLimitField": "max_completion_tokens",
		"auth":             map[string]any{"scheme": "x-api-key", "header": "X-Api-Key", "credentialRef": "key"},
		"endpoint": map[string]any{
			"headers": map[string]any{"x-region": "West", "x-tenant": "A"},
			"query":   map[string]any{"locale": "汉字", "region": ""},
		},
		"models": []any{explicitEntry},
	}

	if _, err := ValidateProvider(implicit); err != nil {
		t.Fatalf("ValidateProvider(implicit) failed: %v", err)
	}
	if _, err := ValidateProvider(explicit); err != nil {
		t.Fatalf("ValidateProvider(explicit) failed: %v", err)
	}

	const goldenHash = "558807ab4c0d095d02c1964a9de651fd519ba78791a4d21f1e27f3446772e275"
	h1, err := ModelBindingHash("prov/org/Text", implicit, entry)
	if err != nil {
		t.Fatalf("ModelBindingHash(implicit): %v", err)
	}
	h2, err := ModelBindingHash("prov/org/Text", explicit, explicitEntry)
	if err != nil {
		t.Fatalf("ModelBindingHash(explicit): %v", err)
	}
	if h1 != goldenHash {
		t.Fatalf("GOLDEN HASH MISMATCH:\n got: %s\nwant: %s", h1, goldenHash)
	}
	if h2 != goldenHash {
		t.Fatalf("explicit hash mismatch:\n got: %s\nwant: %s", h2, goldenHash)
	}

	// Step 9 cross-layer auth.header conflict: provider has auth.header="X-Custom-Key",
	// model overrides endpoint.headers with "x-custom-key" -> 400 invalid-endpoint.
	conflictProv := map[string]any{
		"id":      "prov",
		"baseUrl": "https://example.test/v1",
		"auth":    map[string]any{"scheme": "x-api-key", "credentialRef": "k", "header": "X-Custom-Key"},
		"models": []any{
			map[string]any{
				"id":              "m1",
				"contextTokens":   8192,
				"maxOutputTokens": 512,
				"endpoint":        map[string]any{"headers": map[string]any{"x-custom-key": "dup"}},
			},
		},
	}
	if _, err := ValidateProvider(conflictProv); !errors.IsCode(err, "invalid-endpoint") {
		t.Fatalf("expected invalid-endpoint for cross-layer auth header conflict, got %v", err)
	}

	// Explicit null on per-model override keys must be rejected.
	nullTypeProv := map[string]any{
		"id":      "prov",
		"baseUrl": "https://example.test/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		"models": []any{
			map[string]any{
				"id":              "m1",
				"contextTokens":   8192,
				"maxOutputTokens": 512,
				"type":            nil,
			},
		},
	}
	if _, err := ValidateProvider(nullTypeProv); !errors.IsCode(err, "unsupported-provider") {
		t.Fatalf("expected unsupported-provider for null model.type, got %v", err)
	}

	// ResolveEffectiveProvider idempotency and transport override reset on protocol switch.
	multiProv := map[string]any{
		"id":               "multi",
		"type":             "chat-completions",
		"outputLimitField": "max_tokens",
		"baseUrl":          "https://chat.test/v1",
		"auth":             map[string]any{"scheme": "bearer", "credentialRef": "k1"},
		"models": []any{
			map[string]any{
				"id":              "resp-1",
				"contextTokens":   16384,
				"maxOutputTokens": 2048,
				"type":            "openai-responses",
				"baseUrl":         "https://resp.test/v1",
			},
		},
	}
	if _, err := ValidateProvider(multiProv); err != nil {
		t.Fatalf("ValidateProvider(multiProv) failed: %v", err)
	}
	mEntry := multiProv["models"].([]any)[0].(map[string]any)
	eff := ResolveEffectiveProvider(multiProv, mEntry)
	if eff["type"] != "openai-responses" || eff["baseUrl"] != "https://resp.test/v1" {
		t.Fatalf("unexpected effective provider: %+v", eff)
	}
	if _, leaked := eff["outputLimitField"]; leaked {
		t.Fatal("outputLimitField must reset when model overrides protocol type")
	}
	if _, err := ValidateProvider(eff); err != nil {
		t.Fatalf("ResolveEffectiveProvider output failed ValidateProvider: %v", err)
	}

	// URL & RFC 7230 header edge cases.
	for _, badURL := range []string{
		"http:/example.test/v1",
		"https://@example.test/v1",
		"https://user:pass@example.test/v1",
		"https://example.test/v1?",
		"https://example.test/v1#frag",
		"https://example.test\\evil/v1",
		"https://example.test:99999/v1",
		"https://[::1::2]/v1",
		"https://example.test/%zz",
		"ftp://example.test/v1",
	} {
		bad := map[string]any{
			"id":      "p",
			"baseUrl": badURL,
			"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
			"models":  []any{map[string]any{"id": "m", "contextTokens": 1000, "maxOutputTokens": 100}},
		}
		if _, err := ValidateProvider(bad); !errors.IsCode(err, "invalid-provider-url") {
			t.Fatalf("expected invalid-provider-url for %q, got %v", badURL, err)
		}
	}

	// Valid IPv6 literal with port passes.
	ipv6Prov := map[string]any{
		"id":      "p",
		"baseUrl": "https://[::1]:8443/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		"models":  []any{map[string]any{"id": "m", "contextTokens": 1000, "maxOutputTokens": 100}},
	}
	if _, err := ValidateProvider(ipv6Prov); err != nil {
		t.Fatalf("expected valid IPv6 provider URL, got %v", err)
	}

	// Invalid RFC 7230 header name and reserved x-api-key in endpoint.headers rejected.
	for _, hdrs := range []map[string]any{
		{"Bad Header": "v"},
		{"X-Api-Key": "secret"},
		{"Authorization": "Bearer x"},
		{"X-Space": " leading"},
	} {
		bad := map[string]any{
			"id":       "p",
			"baseUrl":  "https://example.test/v1",
			"auth":     map[string]any{"scheme": "bearer", "credentialRef": "k"},
			"endpoint": map[string]any{"headers": hdrs},
			"models":   []any{map[string]any{"id": "m", "contextTokens": 1000, "maxOutputTokens": 100}},
		}
		if _, err := ValidateProvider(bad); !errors.IsCode(err, "invalid-endpoint") {
			t.Fatalf("expected invalid-endpoint for headers %+v, got %v", hdrs, err)
		}
	}
}

func TestToolOutputLimitsAndProfileToolSkillValidation(t *testing.T) {
	// Adaptive tool output limits parity checks.
	if got := ResolveSingleToolOutputLimit(0, nil); got != DefaultFallbackToolOutputBytes {
		t.Fatalf("fallback limit=%d, want %d", got, DefaultFallbackToolOutputBytes)
	}
	if got := ResolveSingleToolOutputLimit(100_000, nil); got != 40_000 {
		t.Fatalf("100k context single limit=%d, want 40000", got)
	}
	if got := ResolveToolOutputLimit(100_000, nil, 4); got != 20_000 {
		t.Fatalf("100k context batch=4 limit=%d, want 20000", got)
	}
	if got := ResolveSingleToolOutputLimit(2_000_000, nil); got != MaxToolOutputBytes {
		t.Fatalf("2M context ceiling=%d, want %d", got, MaxToolOutputBytes)
	}

	// Reserved tool names & conversation_* prefix.
	if len(ReservedToolNames) != 32 || len(CollaborationToolNames) != 8 {
		t.Fatalf("unexpected reserved/collab counts: %d/%d", len(ReservedToolNames), len(CollaborationToolNames))
	}
	if !IsReservedToolName("conversation_custom_anything") || !IsReservedToolName("read_skill_resource") {
		t.Fatal("IsReservedToolName failed")
	}

	// DefineTool & Fingerprint.
	td, err := DefineTool(ToolOptions{
		Name:        "search_docs",
		Description: "Search documentation",
		Parameters:  map[string]any{"type": "object"},
		Execute:     func(context.Context, any, ToolContext) (any, error) { return "ok", nil },
	})
	if err != nil {
		t.Fatalf("DefineTool failed: %v", err)
	}
	if td.EffectiveKind() != DefaultToolKind || td.EffectiveGroup() != DefaultToolGroup || td.Owner() != ToolOwnerRegistered {
		t.Fatalf("unexpected tool defaults: kind=%q group=%q owner=%q", td.EffectiveKind(), td.EffectiveGroup(), td.Owner())
	}
	if fp, err := td.Fingerprint(); err != nil || len(fp) != 64 {
		t.Fatalf("unexpected fingerprint: %q err=%v", fp, err)
	}
	if _, err := DefineTool(ToolOptions{
		Name:        "conversation_evil",
		Description: "bad",
		Parameters:  map[string]any{"type": "object"},
		Execute:     func(context.Context, any, ToolContext) (any, error) { return nil, nil },
	}); !errors.IsCode(err, "reserved-tool-name") {
		t.Fatalf("expected reserved-tool-name, got %v", err)
	}

	// Group pattern intersection.
	inter := IntersectGroupPatterns([]string{"mcp:*", "db:read"}, []string{"mcp:git*", "db:*"})
	if !slices.Equal(inter, []string{"db:read", "mcp:git*"}) {
		t.Fatalf("unexpected IntersectGroupPatterns: %v", inter)
	}

	// DefineProfile validation.
	maxAtt := uint32(3)
	prof, err := DefineProfile(ProfileOptions{
		ID:           "worker",
		Instructions: "Work cleanly",
		Models:       ProfileModelsOptions{Default: "prov/m1"},
		Tools:        []string{"search_docs"},
		Delegation:   &DelegationOptions{MaxDepth: 2, MaxOpenChildren: 4},
		Limits:       ProfileLimits{ModelRetry: &ModelRetryOptions{MaxAttempts: &maxAtt}},
	})
	if err != nil {
		t.Fatalf("DefineProfile failed: %v", err)
	}
	if prof.Retention != RetentionPersistent || prof.EffectiveToolPool().Mode != ToolPoolLocked {
		t.Fatalf("unexpected profile defaults: %+v", prof)
	}

	// Skill ID/pattern/resource & DiscoveredSkill.ToDefinition strips disk paths.
	if !IsValidSkillID("domain/v1.2_beta-3") || IsValidSkillID("../escape") || IsValidSkillID("a/b/c/d/e/f/g/h/i") {
		t.Fatal("IsValidSkillID failed")
	}
	if !IsValidSkillPattern("domain/*") || !MatchSkillPattern("domain/*", "domain/go") || MatchSkillPattern("domain/*", "domain-go") {
		t.Fatal("Skill pattern matching failed")
	}
	if !IsValidSkillResourcePath("references/guide.md") || IsValidSkillResourcePath("../secret.txt") {
		t.Fatal("IsValidSkillResourcePath failed")
	}
	ds := DiscoveredSkill{
		ID:          "domain/go",
		Name:        "go",
		Description: "Go skill",
		Body:        "# Go",
		RootDir:     "/secret/root",
		SkillDir:    "/secret/root/domain/go",
		FilePath:    "/secret/root/domain/go/SKILL.md",
	}
	sd := ds.ToDefinition()
	if sd.ID != "domain/go" || sd.Name != "go" || sd.Body != "# Go" {
		t.Fatalf("unexpected SkillDefinition: %+v", sd)
	}
}
