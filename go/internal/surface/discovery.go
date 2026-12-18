package surface

import (
	"cmp"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const maxToolSearchItems = 20

func asciiLower(value string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, value)
}

func rankDiscovery[T any](items []T, query string, fields func(T) (id, name, metadata string)) []T {
	query = asciiLower(query)
	terms := make(map[string]struct{})
	for term := range strings.FieldsSeq(query) {
		terms[term] = struct{}{}
	}
	type match struct {
		item                          T
		id                            string
		exact, nameHits, metadataHits int
	}
	matches := make([]match, 0, len(items))
	for _, item := range items {
		id, name, metadata := fields(item)
		result := match{item: item, id: id}
		if query != "*" {
			full, short, metadata := asciiLower(id), asciiLower(name), asciiLower(metadata)
			// Each exact match class outweighs all lower classes.
			if full == query {
				result.exact += 4
			}
			if short == query {
				result.exact += 2
			}
			if strings.HasPrefix(full, query) || strings.HasPrefix(short, query) {
				result.exact++
			}
			for term := range terms {
				if strings.Contains(full, term) || strings.Contains(short, term) {
					result.nameHits++
				}
				if strings.Contains(metadata, term) {
					result.metadataHits++
				}
			}
			if result.exact == 0 && result.nameHits == 0 && result.metadataHits == 0 {
				continue
			}
		}
		matches = append(matches, result)
	}
	slices.SortFunc(matches, func(a, b match) int {
		return cmp.Or(
			cmp.Compare(b.exact, a.exact),
			cmp.Compare(b.nameHits, a.nameHits),
			cmp.Compare(b.metadataHits, a.metadataHits),
			cmp.Compare(a.id, b.id),
		)
	})
	ranked := make([]T, len(matches))
	for i, result := range matches {
		ranked[i] = result.item
	}
	return ranked
}

func shortToolName(name string) string {
	if qualified, ok := strings.CutPrefix(name, "mcp__"); ok {
		if server, short, found := strings.Cut(qualified, "__"); found && server != "" && short != "" {
			return short
		}
	}
	return name
}

// DeferredToolSearch reports one ranked page and the exact names selected independently of that page.
type DeferredToolSearch struct {
	Tools        []*definitions.ToolDefinition
	Admitted     []string
	TotalMatched int
}

// SearchDeferredTools validates selectors and searches only the supplied effective deferred pool.
func SearchDeferredTools(pool []*definitions.ToolDefinition, raw any) (DeferredToolSearch, error) {
	invalid := func(field string) (DeferredToolSearch, error) {
		return DeferredToolSearch{}, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": field})
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return invalid("query")
	}
	if rawNames, byName := obj["names"]; byName {
		var unexpected []string
		for k := range obj {
			if k != "names" {
				unexpected = append(unexpected, k)
			}
		}
		if len(unexpected) > 0 {
			slices.Sort(unexpected)
			return DeferredToolSearch{}, errors.NewService("invalid-arguments", 400, "", map[string]any{
				"field":          "names",
				"reason":         "mutually-exclusive",
				"unexpectedKeys": unexpected,
			})
		}
		names, ok := rawNames.([]any)
		if !ok || len(names) < 1 || len(names) > maxToolSearchItems {
			return invalid("names")
		}
		byCanonicalName := make(map[string]*definitions.ToolDefinition, len(pool))
		for _, tool := range pool {
			byCanonicalName[tool.Name] = tool
		}
		seen := make(map[string]struct{}, len(names))
		result := DeferredToolSearch{}
		for _, rawName := range names {
			name, ok := rawName.(string)
			if !ok || strings.TrimSpace(name) == "" {
				return invalid("names")
			}
			tool := byCanonicalName[name]
			if tool == nil {
				return DeferredToolSearch{}, errors.NewService("invalid-arguments", 400, "", map[string]any{
					"field": "names",
					"name":  name,
				})
			}
			if _, duplicate := seen[name]; duplicate {
				continue
			}
			seen[name] = struct{}{}
			result.Tools = append(result.Tools, tool)
			result.Admitted = append(result.Admitted, name)
		}
		result.TotalMatched = len(result.Tools)
		return result, nil
	}

	var unexpected []string
	for k := range obj {
		if k != "query" && k != "group" && k != "limit" {
			unexpected = append(unexpected, k)
		}
	}
	if len(unexpected) > 0 {
		slices.Sort(unexpected)
		return DeferredToolSearch{}, errors.NewService("invalid-arguments", 400, "", map[string]any{
			"reason":         "unexpected-keys",
			"unexpectedKeys": unexpected,
		})
	}
	query, ok := obj["query"].(string)
	query = strings.TrimSpace(query)
	if !ok || query == "" {
		return invalid("query")
	}
	if rawGroup, exists := obj["group"]; exists {
		group, ok := rawGroup.(string)
		if !ok || strings.TrimSpace(group) == "" {
			return invalid("group")
		}
		filtered := make([]*definitions.ToolDefinition, 0, len(pool))
		for _, tool := range pool {
			if tool.EffectiveGroup() == group {
				filtered = append(filtered, tool)
			}
		}
		pool = filtered
	}
	limit := 10
	if rawLimit, exists := obj["limit"]; exists {
		n, ok := util.ParseSafeNonNegInt(rawLimit)
		if !ok || n < 1 || n > maxToolSearchItems {
			return invalid("limit")
		}
		limit = int(n)
	}

	admitted := []string{}
	if query != "*" {
		var exactShort string
		shortMatches := 0
		for _, tool := range pool {
			if tool.Name == query {
				admitted = append(admitted, tool.Name)
				break
			}
			if shortToolName(tool.Name) == query {
				exactShort = tool.Name
				shortMatches++
			}
		}
		if len(admitted) == 0 && shortMatches == 1 {
			admitted = append(admitted, exactShort)
		}
	}

	ranked := rankDiscovery(pool, query, func(tool *definitions.ToolDefinition) (string, string, string) {
		return tool.Name, shortToolName(tool.Name), tool.Description + " " + tool.EffectiveGroup() + " " + tool.EffectiveKind()
	})
	if len(admitted) != 0 {
		// A case-folded match must not hide the exact selection behind the page limit.
		i := slices.IndexFunc(ranked, func(tool *definitions.ToolDefinition) bool { return tool.Name == admitted[0] })
		if i > 0 {
			selected := ranked[i]
			copy(ranked[1:i+1], ranked[:i])
			ranked[0] = selected
		}
	}
	return DeferredToolSearch{
		Tools:        ranked[:min(len(ranked), limit)],
		Admitted:     admitted,
		TotalMatched: len(ranked),
	}, nil
}
