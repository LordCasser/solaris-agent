package surface

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"gopkg.in/yaml.v3"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

var knownFrontmatterKeys = []string{
	"name",
	"description",
	"license",
	"compatibility",
	"metadata",
	"allowed-tools",
}

func skillDiag(
	severity definitions.SkillDiagnosticSeverity,
	code string,
	message string,
	path string,
	skillID string,
) definitions.SkillDiscoveryDiagnostic {
	return definitions.SkillDiscoveryDiagnostic{
		Severity: severity,
		Code:     code,
		Message:  message,
		Path:     path,
		SkillID:  skillID,
	}
}

func severityFor(strict bool) definitions.SkillDiagnosticSeverity {
	if strict {
		return definitions.SkillDiagnosticError
	}
	return definitions.SkillDiagnosticWarning
}

// SplitAllowedTools performs parenthesis-depth-aware and quote-aware whitespace splitting for
// `allowed-tools` strings (e.g. `"Bash(git status) Read"` -> `["Bash(git status)", "Read"]`).
func SplitAllowedTools(raw string) []string {
	var out []string
	var cur strings.Builder
	parenDepth := 0
	inSingle := false
	inDouble := false
	escape := false

	for _, ch := range raw {
		if escape {
			cur.WriteRune(ch)
			escape = false
			continue
		}
		if inDouble && ch == '\\' {
			cur.WriteRune(ch)
			escape = true
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			cur.WriteRune(ch)
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			cur.WriteRune(ch)
			continue
		}
		if !inSingle && !inDouble {
			switch {
			case ch == '(':
				parenDepth++
				cur.WriteRune(ch)
				continue
			case ch == ')':
				if parenDepth > 0 {
					parenDepth--
				}
				cur.WriteRune(ch)
				continue
			case unicode.IsSpace(ch) && parenDepth == 0:
				if cur.Len() > 0 {
					out = append(out, cur.String())
					cur.Reset()
				}
				continue
			}
		}
		cur.WriteRune(ch)
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

func isValidAgentSkillsName(name string) bool {
	n := utf8.RuneCountInString(name)
	if n == 0 || n > 64 {
		return false
	}
	if strings.HasPrefix(name, "-") || strings.HasSuffix(name, "-") || strings.Contains(name, "--") {
		return false
	}
	for _, r := range name {
		if unicode.IsLower(r) || (r >= '0' && r <= '9') || r == '-' {
			continue
		}
		return false
	}
	return true
}

func isASCIIString(s string) bool {
	for i := range len(s) {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

func leadingSpaces(line string) int {
	n := 0
	for n < len(line) && line[n] == ' ' {
		n++
	}
	return n
}

func isClosingDelimiter(line string) bool {
	if len(line) == 0 || line[0] == ' ' || line[0] == '\t' {
		return false
	}
	t := strings.TrimRight(line, " \t")
	return t == "---" || t == "..."
}

// parseBlockScalarIndicator checks whether valRaw begins a YAML literal/folded block scalar (`|`/`>`)
// returning (ok, explicitIndent). Used during delimiter scanning so indented `---` inside a block
// scalar never prematurely terminates frontmatter.
func parseBlockScalarIndicator(valRaw string) (bool, int) {
	s := strings.TrimLeft(valRaw, " \t")
	// Strip trailing inline comment starting after whitespace.
	for i := range len(s) {
		if s[i] == '#' && (i == 0 || s[i-1] == ' ' || s[i-1] == '\t') {
			s = s[:i]
			break
		}
	}
	s = strings.TrimSpace(s)
	if len(s) == 0 || (s[0] != '|' && s[0] != '>') {
		return false, 0
	}
	chompSeen := false
	explicitIndent := 0
	for i := 1; i < len(s); i++ {
		b := s[i]
		switch {
		case (b == '-' || b == '+') && !chompSeen:
			chompSeen = true
		case b >= '1' && b <= '9' && explicitIndent == 0:
			explicitIndent = int(b - '0')
		default:
			return false, 0
		}
	}
	return true, explicitIndent
}

func splitFirstMappingColon(line string) (string, string, bool) {
	inSingle := false
	inDouble := false
	escape := false
	seenKeyChar := false
	quotedKeyClosed := false
	for i := 0; i < len(line); i++ {
		b := line[i]
		if escape {
			escape = false
			continue
		}
		if inDouble {
			if b == '\\' {
				escape = true
			} else if b == '"' {
				inDouble = false
				quotedKeyClosed = true
			}
			continue
		}
		if inSingle {
			if b == '\'' {
				if i+1 < len(line) && line[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
				quotedKeyClosed = true
			}
			continue
		}
		if !seenKeyChar {
			if b == ' ' || b == '\t' {
				continue
			}
			seenKeyChar = true
			if b == '\'' {
				inSingle = true
				continue
			}
			if b == '"' {
				inDouble = true
				continue
			}
		}
		if b == ':' {
			if quotedKeyClosed || i+1 == len(line) || line[i+1] == ' ' || line[i+1] == '\t' {
				return line[:i], line[i+1:], true
			}
		} else if b != ' ' && b != '\t' {
			quotedKeyClosed = false
		}
	}
	return "", "", false
}

// ParseSkillMarkdown parses an `agentskills.io` SKILL.md document using `gopkg.in/yaml.v3`.
// Strips optional UTF-8 BOM, normalizes CRLF/CR to LF, protects indented `---` inside YAML block
// scalars, enforces 1-level string `metadata`, parenthesis-aware `allowed-tools` splitting, and
// `MaxSkillBodyBytes`. Never returns a Go error on malformed YAML/frontmatter; all parse and
// validation issues are reported in `result.Diagnostics`.
func ParseSkillMarkdown(content []byte, opts definitions.ParseSkillOptions) (*definitions.SkillMarkdownParseResult, error) {
	validation := cmp.Or(opts.Validation, definitions.SkillValidationLenient)
	if validation != definitions.SkillValidationLenient && validation != definitions.SkillValidationStrict {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"field":      "validation",
			"validation": string(validation),
		})
	}
	strict := validation == definitions.SkillValidationStrict
	var diagnostics []definitions.SkillDiscoveryDiagnostic

	if !utf8.Valid(content) {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"invalid-frontmatter",
			"SKILL.md content is not valid UTF-8.",
			"",
			"",
		))
		return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	// 1. Strip optional UTF-8 BOM and normalize line endings.
	noBOM := bytes.TrimPrefix(content, []byte{0xEF, 0xBB, 0xBF})
	normalized := strings.ReplaceAll(string(noBOM), "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	lines := strings.Split(normalized, "\n")

	if len(lines) == 0 || len(lines[0]) == 0 || lines[0][0] == ' ' || lines[0][0] == '\t' || strings.TrimRight(lines[0], " \t") != "---" {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"missing-frontmatter",
			"SKILL.md must begin with a YAML frontmatter '---' delimiter on line 1.",
			"",
			"",
		))
		return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	// 2. Scan for top-level closing delimiter while tracking YAML block scalars so indented `---`
	// never prematurely closes frontmatter.
	closeIdx := -1
	inBlock := false
	blockParentIndent := 0
	blockIndent := 0 // 0 = auto-detect on first non-empty block line
	for idx := 1; idx < len(lines); idx++ {
		line := lines[idx]
		if inBlock {
			if strings.TrimSpace(line) == "" {
				continue
			}
			ind := leadingSpaces(line)
			if ind > blockParentIndent && (blockIndent == 0 || ind >= blockIndent) {
				if blockIndent == 0 {
					blockIndent = ind
				}
				continue
			}
			inBlock = false
			blockIndent = 0
		}

		if isClosingDelimiter(line) {
			closeIdx = idx
			break
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if _, valRaw, ok := splitFirstMappingColon(line); ok {
			if isBlk, expInd := parseBlockScalarIndicator(valRaw); isBlk {
				inBlock = true
				blockParentIndent = leadingSpaces(line)
				if expInd > 0 {
					blockIndent = blockParentIndent + expInd
				} else {
					blockIndent = 0
				}
			}
		}
	}

	if closeIdx < 0 {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"unterminated-frontmatter",
			"YAML frontmatter is missing a closing '---' or '...' delimiter.",
			"",
			"",
		))
		return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	fmText := strings.Join(lines[1:closeIdx], "\n")
	body := ""
	if closeIdx+1 < len(lines) {
		body = strings.TrimSpace(strings.Join(lines[closeIdx+1:], "\n"))
	}

	// 3. Parse frontmatter via gopkg.in/yaml.v3 into yaml.Node AST so scalar types, duplicates,
	// and 1-level metadata string values are preserved faithfully without implicit coercion.
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(fmText), &doc); err != nil {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"invalid-frontmatter",
			fmt.Sprintf("Invalid YAML frontmatter: %v", err),
			"",
			"",
		))
		return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	var (
		name         string
		description  string
		license      string
		compatRaw    string
		hasCompat    bool
		metadata     map[string]string
		allowedTools []string
		hasError     bool
	)

	if doc.Kind == yaml.DocumentNode && len(doc.Content) > 0 {
		root := doc.Content[0]
		if root.Kind == yaml.ScalarNode && root.Tag == "!!null" {
			// Empty frontmatter document -> handled by missing required field checks below.
		} else if root.Kind != yaml.MappingNode {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticError,
				"invalid-frontmatter",
				"YAML frontmatter must be a mapping.",
				"",
				"",
			))
			return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
		} else {
			seenKeys := make(map[string]struct{}, len(root.Content)/2)
			for i := 0; i+1 < len(root.Content); i += 2 {
				kNode := root.Content[i]
				vNode := root.Content[i+1]
				if kNode.Kind != yaml.ScalarNode || kNode.Value == "" {
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticError,
						"invalid-frontmatter",
						"Empty or non-scalar YAML frontmatter key.",
						"",
						"",
					))
					hasError = true
					continue
				}
				key := kNode.Value
				if _, dup := seenKeys[key]; dup {
					diagnostics = append(diagnostics, skillDiag(
						severityFor(strict),
						"duplicate-frontmatter-key",
						fmt.Sprintf("Duplicate frontmatter key '%s'.", key),
						"",
						"",
					))
					if strict {
						hasError = true
					}
				}
				seenKeys[key] = struct{}{}

				if vNode.Kind == yaml.AliasNode {
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticError,
						"invalid-frontmatter",
						fmt.Sprintf("YAML aliases are not allowed in frontmatter field '%s'.", key),
						"",
						"",
					))
					hasError = true
					continue
				}

				if !slices.Contains(knownFrontmatterKeys, key) {
					diagnostics = append(diagnostics, skillDiag(
						severityFor(strict),
						"unknown-frontmatter-key",
						fmt.Sprintf("Unknown frontmatter key '%s'.", key),
						"",
						"",
					))
					if strict {
						hasError = true
					}
					continue
				}

				switch key {
				case "name", "description", "license", "compatibility":
					if vNode.Kind != yaml.ScalarNode {
						diagnostics = append(diagnostics, skillDiag(
							definitions.SkillDiagnosticError,
							"invalid-frontmatter",
							fmt.Sprintf("Frontmatter field '%s' must be a scalar string.", key),
							"",
							"",
						))
						hasError = true
						continue
					}
					val := vNode.Value
					if vNode.Tag == "!!null" && vNode.Style == 0 && (val == "" || val == "null" || val == "~") {
						val = ""
					}
					switch key {
					case "name":
						name = val
					case "description":
						description = val
					case "license":
						if t := strings.TrimSpace(val); t != "" {
							license = t
						}
					case "compatibility":
						hasCompat = true
						compatRaw = val
					}

				case "metadata":
					if vNode.Kind == yaml.ScalarNode && vNode.Tag == "!!null" && vNode.Style == 0 && (vNode.Value == "" || vNode.Value == "null" || vNode.Value == "~") {
						metadata = map[string]string{}
						continue
					}
					if vNode.Kind != yaml.MappingNode {
						diagnostics = append(diagnostics, skillDiag(
							severityFor(strict),
							"invalid-metadata",
							"Frontmatter 'metadata' must be a 1-level string map.",
							"",
							"",
						))
						if strict {
							hasError = true
						}
						continue
					}
					m := make(map[string]string, len(vNode.Content)/2)
					for j := 0; j+1 < len(vNode.Content); j += 2 {
						mkNode := vNode.Content[j]
						mvNode := vNode.Content[j+1]
						if mkNode.Kind != yaml.ScalarNode || mkNode.Value == "" {
							diagnostics = append(diagnostics, skillDiag(
								severityFor(strict),
								"invalid-metadata",
								"Metadata key must be a non-empty scalar string.",
								"",
								"",
							))
							if strict {
								hasError = true
							}
							continue
						}
						if mvNode.Kind != yaml.ScalarNode {
							diagnostics = append(diagnostics, skillDiag(
								severityFor(strict),
								"invalid-metadata",
								fmt.Sprintf("Metadata key '%s' has a nested non-scalar value which is not allowed.", mkNode.Value),
								"",
								"",
							))
							if strict {
								hasError = true
							}
							continue
						}
						mv := mvNode.Value
						if mvNode.Tag == "!!null" && mvNode.Style == 0 && (mv == "" || mv == "null" || mv == "~") {
							mv = ""
						}
						m[mkNode.Value] = mv
					}
					metadata = m

				case "allowed-tools":
					switch vNode.Kind {
					case yaml.ScalarNode:
						if vNode.Tag == "!!null" && vNode.Style == 0 && (vNode.Value == "" || vNode.Value == "null" || vNode.Value == "~") {
							allowedTools = nil
						} else {
							allowedTools = SplitAllowedTools(vNode.Value)
						}
					case yaml.SequenceNode:
						list := make([]string, 0, len(vNode.Content))
						for _, item := range vNode.Content {
							if item.Kind != yaml.ScalarNode {
								diagnostics = append(diagnostics, skillDiag(
									definitions.SkillDiagnosticError,
									"invalid-frontmatter",
									"Nested collections are not allowed inside 'allowed-tools'.",
									"",
									"",
								))
								hasError = true
								continue
							}
							if item.Tag == "!!null" && item.Style == 0 && item.Value == "" {
								continue
							}
							if it := strings.TrimSpace(item.Value); it != "" {
								list = append(list, it)
							}
						}
						allowedTools = list
					default:
						diagnostics = append(diagnostics, skillDiag(
							definitions.SkillDiagnosticError,
							"invalid-frontmatter",
							"Frontmatter 'allowed-tools' must be a string or list of strings.",
							"",
							"",
						))
						hasError = true
					}
				}
			}
		}
	}

	// 4. Validate parsed fields per agentskills.io + lenient/strict rules.
	normName := strings.TrimSpace(name)
	if normName == "" {
		diagnostics = append(diagnostics, skillDiag(
			severityFor(strict),
			"missing-name",
			"Frontmatter is missing required 'name' field.",
			"",
			"",
		))
		if strict {
			hasError = true
		}
	} else {
		if !isValidAgentSkillsName(normName) {
			diagnostics = append(diagnostics, skillDiag(
				severityFor(strict),
				"invalid-skill-name",
				fmt.Sprintf("Skill name '%s' does not satisfy agentskills.io naming rules (1-64 lowercase chars/digits/single hyphens).", normName),
				"",
				normName,
			))
			if strict {
				hasError = true
			}
		}
		if !isASCIIString(normName) {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticWarning,
				"non-ascii-skill-name",
				fmt.Sprintf("Skill name '%s' contains non-ASCII characters; Solaris runtime SKILL_ID requires pure ASCII.", normName),
				"",
				normName,
			))
		}
	}

	normDesc := strings.TrimSpace(description)
	if normDesc == "" {
		// Missing or blank description is ALWAYS an error in both lenient and strict modes.
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"missing-description",
			"Frontmatter is missing a non-empty 'description' field.",
			"",
			normName,
		))
		hasError = true
	} else if utf8.RuneCountInString(normDesc) > 1024 {
		diagnostics = append(diagnostics, skillDiag(
			severityFor(strict),
			"description-too-long",
			"Frontmatter 'description' exceeds 1024 characters.",
			"",
			normName,
		))
		if strict {
			hasError = true
		}
	}

	normCompat := ""
	if hasCompat {
		tc := strings.TrimSpace(compatRaw)
		if tc == "" || utf8.RuneCountInString(tc) > 500 {
			diagnostics = append(diagnostics, skillDiag(
				severityFor(strict),
				"invalid-compatibility",
				"Frontmatter 'compatibility' must be 1-500 characters.",
				"",
				normName,
			))
			if strict {
				hasError = true
			}
		}
		normCompat = tc
	}

	if len(body) > definitions.MaxSkillBodyBytes {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"body-too-large",
			fmt.Sprintf("SKILL.md body size (%d bytes) exceeds MaxSkillBodyBytes (%d).", len(body), definitions.MaxSkillBodyBytes),
			"",
			normName,
		))
		hasError = true
	} else if body == "" {
		diagnostics = append(diagnostics, skillDiag(
			severityFor(strict),
			"empty-skill-body",
			"SKILL.md has an empty Markdown body after frontmatter.",
			"",
			normName,
		))
		if strict {
			hasError = true
		}
	}

	if hasError {
		return &definitions.SkillMarkdownParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	return &definitions.SkillMarkdownParseResult{
		Skill: &definitions.ParsedSkill{
			Name:          normName,
			Description:   normDesc,
			Body:          body,
			License:       license,
			Compatibility: normCompat,
			Metadata:      metadata,
			AllowedTools:  allowedTools,
		},
		Diagnostics: diagnostics,
	}, nil
}

func findExactSkillMD(dir string) (string, bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false, err
	}
	for _, entry := range entries {
		if entry.Name() == "SKILL.md" {
			return filepath.Join(dir, "SKILL.md"), true, nil
		}
	}
	return "", false, nil
}

func classifyResourceKind(relPOSIX string) definitions.SkillResourceKind {
	switch {
	case strings.HasPrefix(relPOSIX, "scripts/"):
		return definitions.SkillResourceScript
	case strings.HasPrefix(relPOSIX, "references/"):
		return definitions.SkillResourceReference
	case strings.HasPrefix(relPOSIX, "assets/"):
		return definitions.SkillResourceAsset
	default:
		return definitions.SkillResourceOther
	}
}

func enumerateSkillResources(
	skillDir string,
	ignoreSet map[string]struct{},
	maxResources int,
	diagnostics *[]definitions.SkillDiscoveryDiagnostic,
	skillID string,
) ([]definitions.SkillResourceEntry, bool) {
	type frame struct {
		dir      string
		relParts []string
	}
	var entries []definitions.SkillResourceEntry
	stack := []frame{{dir: skillDir}}

	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		dirEntries, err := os.ReadDir(cur.dir)
		if err != nil {
			continue
		}
		names := make([]string, 0, len(dirEntries))
		for _, de := range dirEntries {
			names = append(names, de.Name())
		}
		slices.Sort(names)

		var subdirs []frame
		for _, name := range names {
			fullPath := filepath.Join(cur.dir, name)
			info, err := os.Lstat(fullPath)
			if err != nil {
				continue
			}
			if info.Mode()&os.ModeSymlink != 0 {
				*diagnostics = append(*diagnostics, skillDiag(
					definitions.SkillDiagnosticWarning,
					"symlink-skipped",
					fmt.Sprintf("Skipped symlink inside skill directory: %s", fullPath),
					fullPath,
					skillID,
				))
				continue
			}
			if info.IsDir() {
				if _, ignored := ignoreSet[name]; ignored {
					continue
				}
				nextParts := make([]string, len(cur.relParts)+1)
				copy(nextParts, cur.relParts)
				nextParts[len(cur.relParts)] = name
				subdirs = append(subdirs, frame{dir: fullPath, relParts: nextParts})
			} else if info.Mode().IsRegular() {
				if len(cur.relParts) == 0 && name == "SKILL.md" {
					continue
				}
				fileParts := make([]string, len(cur.relParts)+1)
				copy(fileParts, cur.relParts)
				fileParts[len(cur.relParts)] = name
				relPOSIX := strings.Join(fileParts, "/")
				entries = append(entries, definitions.SkillResourceEntry{
					Path:  relPOSIX,
					Kind:  classifyResourceKind(relPOSIX),
					Bytes: uint64(max(info.Size(), 0)),
				})
			}
		}
		for i := len(subdirs) - 1; i >= 0; i-- {
			stack = append(stack, subdirs[i])
		}
	}

	slices.SortFunc(entries, func(a, b definitions.SkillResourceEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	truncated := len(entries) > maxResources
	if truncated {
		entries = entries[:maxResources]
	}
	return entries, truncated
}

// ParseSkillDir parses a single `agentskills.io` skill directory containing exact case-sensitive
// `"SKILL.md"` and enumerates bundled resources (scripts/references/assets/other) without reading
// resource contents and without following symlinks (`os.Lstat`).
//
// Returns `*errors.ServiceError` (`400 invalid-skill`) if dir does not exist, is not a directory,
// or is a symlink. Missing `"SKILL.md"`, symlinked `"SKILL.md"`, or frontmatter errors return a
// non-nil result with `Skill == nil` and structured `Diagnostics`.
func ParseSkillDir(dir string, opts definitions.ParseSkillOptions) (*definitions.SkillDirParseResult, error) {
	defaultIgnore := make(map[string]struct{}, len(definitions.DefaultSkillIgnoreDirs))
	for _, d := range definitions.DefaultSkillIgnoreDirs {
		defaultIgnore[d] = struct{}{}
	}
	return parseSkillDirWithIgnores(dir, opts, defaultIgnore)
}

func parseSkillDirWithIgnores(
	dir string,
	opts definitions.ParseSkillOptions,
	ignoreSet map[string]struct{},
) (*definitions.SkillDirParseResult, error) {
	validation := cmp.Or(opts.Validation, definitions.SkillValidationLenient)
	if validation != definitions.SkillValidationLenient && validation != definitions.SkillValidationStrict {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"field":      "validation",
			"validation": string(validation),
		})
	}
	maxResources := opts.MaxResourcesPerSkill
	if maxResources <= 0 {
		maxResources = definitions.DefaultMaxResourcesPerSkill
	}

	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"path":   dir,
			"reason": "not-found",
		})
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"path":   dir,
			"reason": "symlink-not-allowed",
		})
	}
	if !info.IsDir() {
		return nil, errors.NewService("invalid-skill", 400, "", map[string]any{
			"path":   dir,
			"reason": "not-a-directory",
		})
	}

	strict := validation == definitions.SkillValidationStrict
	var diagnostics []definitions.SkillDiscoveryDiagnostic

	skillMDPath, found, err := findExactSkillMD(dir)
	if err != nil {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"unreadable-file",
			fmt.Sprintf("Failed to read directory '%s'.", dir),
			dir,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}
	if !found {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"missing-skill-md",
			fmt.Sprintf("Directory '%s' does not contain exact 'SKILL.md'.", dir),
			dir,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	mdInfo, err := os.Lstat(skillMDPath)
	if err != nil {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"unreadable-file",
			fmt.Sprintf("Failed to stat '%s'.", skillMDPath),
			skillMDPath,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}
	if mdInfo.Mode()&os.ModeSymlink != 0 {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticWarning,
			"symlink-skipped",
			fmt.Sprintf("Skipped symlinked SKILL.md at '%s'.", skillMDPath),
			skillMDPath,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}
	if !mdInfo.Mode().IsRegular() {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"unreadable-file",
			fmt.Sprintf("'%s' is not a regular file.", skillMDPath),
			skillMDPath,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	raw, err := os.ReadFile(skillMDPath)
	if err != nil {
		diagnostics = append(diagnostics, skillDiag(
			definitions.SkillDiagnosticError,
			"unreadable-file",
			fmt.Sprintf("Failed to read '%s'.", skillMDPath),
			skillMDPath,
			"",
		))
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	parsedRes, err := ParseSkillMarkdown(raw, opts)
	if err != nil {
		return nil, err
	}
	for _, d := range parsedRes.Diagnostics {
		if d.Path == "" {
			d.Path = skillMDPath
		}
		diagnostics = append(diagnostics, d)
	}
	if parsedRes.Skill == nil {
		return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
	}

	parsed := parsedRes.Skill
	dirName := filepath.Base(dir)
	resolvedName := parsed.Name
	if resolvedName != "" {
		if dirName != "" && dirName != "." && dirName != string(filepath.Separator) && resolvedName != dirName {
			diagnostics = append(diagnostics, skillDiag(
				severityFor(strict),
				"name-dir-mismatch",
				fmt.Sprintf("Frontmatter name '%s' does not match directory name '%s'.", resolvedName, dirName),
				skillMDPath,
				resolvedName,
			))
			if strict {
				return &definitions.SkillDirParseResult{Skill: nil, Diagnostics: diagnostics}, nil
			}
		}
	} else {
		resolvedName = dirName
	}

	resources, truncated := enumerateSkillResources(dir, ignoreSet, maxResources, &diagnostics, resolvedName)
	sha256Hex := util.SHA256Hex([]byte(parsed.Body))
	rootDir := filepath.Dir(dir)

	return &definitions.SkillDirParseResult{
		Skill: &definitions.DiscoveredSkill{
			ID:                 resolvedName,
			Name:               resolvedName,
			Description:        parsed.Description,
			Body:               parsed.Body,
			SHA256:             sha256Hex,
			License:            parsed.License,
			Compatibility:      parsed.Compatibility,
			Metadata:           parsed.Metadata,
			AllowedTools:       parsed.AllowedTools,
			Resources:          resources,
			ResourcesTruncated: truncated,
			RootDir:            rootDir,
			SkillDir:           dir,
			FilePath:           skillMDPath,
		},
		Diagnostics: diagnostics,
	}, nil
}

type resolvedDiscoverOptions struct {
	idStrategy           definitions.SkillIDStrategy
	idPrefix             string
	onDuplicate          definitions.SkillDuplicatePolicy
	validation           definitions.SkillValidationMode
	maxDepth             int
	maxDirectories       int
	maxResourcesPerSkill int
	ignoreDirs           []string
}

func resolveDiscoverOptions(opts definitions.DiscoverSkillsOptions) (resolvedDiscoverOptions, error) {
	idStrategy := cmp.Or(opts.IDStrategy, definitions.SkillIDStrategyRelativePath)
	if idStrategy != definitions.SkillIDStrategyRelativePath && idStrategy != definitions.SkillIDStrategyName {
		return resolvedDiscoverOptions{}, errors.NewService("invalid-skill", 400, "", map[string]any{"field": "idStrategy"})
	}
	onDup := cmp.Or(opts.OnDuplicate, definitions.SkillDuplicateFirstWins)
	if onDup != definitions.SkillDuplicateFirstWins && onDup != definitions.SkillDuplicateLastWins && onDup != definitions.SkillDuplicateError {
		return resolvedDiscoverOptions{}, errors.NewService("invalid-skill", 400, "", map[string]any{"field": "onDuplicate"})
	}
	validation := cmp.Or(opts.Validation, definitions.SkillValidationLenient)
	if validation != definitions.SkillValidationLenient && validation != definitions.SkillValidationStrict {
		return resolvedDiscoverOptions{}, errors.NewService("invalid-skill", 400, "", map[string]any{"field": "validation"})
	}
	if opts.IDPrefix != "" && !definitions.IsValidSkillID(opts.IDPrefix) {
		return resolvedDiscoverOptions{}, errors.NewService("invalid-skill-id", 400, "", map[string]any{"idPrefix": opts.IDPrefix})
	}
	maxDepth := opts.MaxDepth
	if maxDepth <= 0 {
		maxDepth = definitions.DefaultDiscoverMaxDepth
	}
	maxDirs := opts.MaxDirectories
	if maxDirs <= 0 {
		maxDirs = definitions.DefaultDiscoverMaxDirectories
	}
	maxRes := opts.MaxResourcesPerSkill
	if maxRes <= 0 {
		maxRes = definitions.DefaultMaxResourcesPerSkill
	}
	var ignoreDirs []string
	if opts.IgnoreDirs == nil {
		ignoreDirs = slices.Clone(definitions.DefaultSkillIgnoreDirs)
	} else {
		ignoreDirs = slices.Clone(opts.IgnoreDirs)
	}
	return resolvedDiscoverOptions{
		idStrategy:           idStrategy,
		idPrefix:             opts.IDPrefix,
		onDuplicate:          onDup,
		validation:           validation,
		maxDepth:             maxDepth,
		maxDirectories:       maxDirs,
		maxResourcesPerSkill: maxRes,
		ignoreDirs:           ignoreDirs,
	}, nil
}

// DiscoverSkills discovers `agentskills.io` skill directories across one or more ordered root
// directories with bounded depth and directory count, zero symlink following, ignore-dir filtering,
// configurable ID strategy & duplicate policy, and lenient/strict validation.
func DiscoverSkills(roots []string, opts definitions.DiscoverSkillsOptions) (*definitions.SkillDiscoveryResult, error) {
	ropts, err := resolveDiscoverOptions(opts)
	if err != nil {
		return nil, err
	}

	ignoreSet := make(map[string]struct{}, len(ropts.ignoreDirs))
	for _, d := range ropts.ignoreDirs {
		ignoreSet[d] = struct{}{}
	}
	parseOpts := definitions.ParseSkillOptions{
		Validation:           ropts.validation,
		MaxResourcesPerSkill: ropts.maxResourcesPerSkill,
	}

	var diagnostics []definitions.SkillDiscoveryDiagnostic
	skillsByID := make(map[string]definitions.DiscoveredSkill)
	erroredDuplicateIDs := make(map[string]struct{})
	dirsVisited := 0
	dirLimitWarned := false

	type scanFrame struct {
		dir      string
		relParts []string
		depth    int
	}

	for _, rawRoot := range roots {
		root := filepath.Clean(rawRoot)
		info, err := os.Lstat(root)
		if err != nil {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticWarning,
				"root-not-found",
				fmt.Sprintf("Skill discovery root not found: '%s'.", root),
				root,
				"",
			))
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticWarning,
				"symlink-skipped",
				fmt.Sprintf("Skipped symlinked discovery root: '%s'.", root),
				root,
				"",
			))
			continue
		}
		if !info.IsDir() {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticWarning,
				"root-not-found",
				fmt.Sprintf("Skill discovery root is not a directory: '%s'.", root),
				root,
				"",
			))
			continue
		}

		// Root-level SKILL.md -> ignore & warn, still scan child subdirectories.
		if rootMD, found, err := findExactSkillMD(root); err == nil && found {
			diagnostics = append(diagnostics, skillDiag(
				definitions.SkillDiagnosticWarning,
				"root-skill-ignored",
				fmt.Sprintf("Ignored SKILL.md placed directly inside root directory '%s'; skills must reside in subdirectories.", root),
				rootMD,
				"",
			))
		}

		var stack []scanFrame
		if topEntries, err := os.ReadDir(root); err == nil {
			names := make([]string, 0, len(topEntries))
			for _, de := range topEntries {
				names = append(names, de.Name())
			}
			slices.Sort(names)
			for i := len(names) - 1; i >= 0; i-- {
				name := names[i]
				childPath := filepath.Join(root, name)
				cm, err := os.Lstat(childPath)
				if err != nil {
					continue
				}
				if cm.Mode()&os.ModeSymlink != 0 {
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticWarning,
						"symlink-skipped",
						fmt.Sprintf("Skipped symlink during skill discovery: '%s'.", childPath),
						childPath,
						"",
					))
					continue
				}
				if cm.IsDir() {
					if _, ignored := ignoreSet[name]; !ignored {
						stack = append(stack, scanFrame{dir: childPath, relParts: []string{name}, depth: 1})
					}
				}
			}
		}

		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]

			if cur.depth > ropts.maxDepth {
				diagnostics = append(diagnostics, skillDiag(
					definitions.SkillDiagnosticWarning,
					"scan-limit-reached",
					fmt.Sprintf("Reached max_depth (%d) while scanning '%s'.", ropts.maxDepth, cur.dir),
					cur.dir,
					"",
				))
				continue
			}
			if dirsVisited >= ropts.maxDirectories {
				if !dirLimitWarned {
					dirLimitWarned = true
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticWarning,
						"scan-limit-reached",
						fmt.Sprintf("Reached max_directories (%d) during skill discovery.", ropts.maxDirectories),
						cur.dir,
						"",
					))
				}
				break
			}
			dirsVisited++

			_, hasSkillMD, err := findExactSkillMD(cur.dir)
			if err != nil {
				diagnostics = append(diagnostics, skillDiag(
					definitions.SkillDiagnosticWarning,
					"unreadable-file",
					fmt.Sprintf("Failed to read directory '%s'.", cur.dir),
					cur.dir,
					"",
				))
				continue
			}

			if hasSkillMD {
				// Found a skill directory -> parse it and STOP descending further.
				dirRes, err := parseSkillDirWithIgnores(cur.dir, parseOpts, ignoreSet)
				if err != nil {
					code := "invalid-skill"
					if se, ok := errors.AsServiceError(err); ok {
						code = se.Code
					}
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticError,
						code,
						fmt.Sprintf("Failed to parse skill directory '%s'.", cur.dir),
						cur.dir,
						"",
					))
					continue
				}
				if dirRes.Skill == nil {
					diagnostics = append(diagnostics, dirRes.Diagnostics...)
					continue
				}
				skill := *dirRes.Skill

				// DiscoverSkills ALWAYS requires a non-empty body in both lenient and strict modes.
				if strings.TrimSpace(skill.Body) == "" {
					upgraded := false
					for idx := range dirRes.Diagnostics {
						if dirRes.Diagnostics[idx].Code == "empty-skill-body" {
							dirRes.Diagnostics[idx].Severity = definitions.SkillDiagnosticError
							upgraded = true
						}
					}
					if !upgraded {
						dirRes.Diagnostics = append(dirRes.Diagnostics, skillDiag(
							definitions.SkillDiagnosticError,
							"empty-skill-body",
							"Discovered SKILL.md has an empty body and was skipped.",
							skill.FilePath,
							skill.Name,
						))
					}
					diagnostics = append(diagnostics, dirRes.Diagnostics...)
					continue
				}

				diagnostics = append(diagnostics, dirRes.Diagnostics...)

				baseID := skill.Name
				if ropts.idStrategy == definitions.SkillIDStrategyRelativePath {
					baseID = strings.Join(cur.relParts, "/")
				}
				derivedID := baseID
				if ropts.idPrefix != "" {
					derivedID = ropts.idPrefix + "/" + baseID
				}
				if !definitions.IsValidSkillID(derivedID) {
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticError,
						"invalid-skill-id",
						fmt.Sprintf("Derived skill ID '%s' is not a valid ASCII SKILL_ID.", derivedID),
						skill.FilePath,
						derivedID,
					))
					continue
				}

				skill.ID = derivedID
				skill.RootDir = root

				_, exists := skillsByID[derivedID]
				_, erroredDup := erroredDuplicateIDs[derivedID]
				if exists || erroredDup {
					switch ropts.onDuplicate {
					case definitions.SkillDuplicateFirstWins:
						diagnostics = append(diagnostics, skillDiag(
							definitions.SkillDiagnosticWarning,
							"duplicate-skill-id",
							fmt.Sprintf("Duplicate skill ID '%s' skipped (first-wins).", derivedID),
							skill.FilePath,
							derivedID,
						))
					case definitions.SkillDuplicateLastWins:
						diagnostics = append(diagnostics, skillDiag(
							definitions.SkillDiagnosticWarning,
							"duplicate-skill-id",
							fmt.Sprintf("Duplicate skill ID '%s' replaced earlier entry (last-wins).", derivedID),
							skill.FilePath,
							derivedID,
						))
						skillsByID[derivedID] = skill
					case definitions.SkillDuplicateError:
						diagnostics = append(diagnostics, skillDiag(
							definitions.SkillDiagnosticError,
							"duplicate-skill-id",
							fmt.Sprintf("Duplicate skill ID '%s' rejected (on_duplicate=error).", derivedID),
							skill.FilePath,
							derivedID,
						))
						delete(skillsByID, derivedID)
						erroredDuplicateIDs[derivedID] = struct{}{}
					}
				} else {
					skillsByID[derivedID] = skill
				}
				continue
			}

			// Not a skill directory -> descend into child subdirectories in ascending UTF-8 order.
			childEntries, err := os.ReadDir(cur.dir)
			if err != nil {
				continue
			}
			names := make([]string, 0, len(childEntries))
			for _, de := range childEntries {
				names = append(names, de.Name())
			}
			slices.Sort(names)
			for i := len(names) - 1; i >= 0; i-- {
				name := names[i]
				childPath := filepath.Join(cur.dir, name)
				cm, err := os.Lstat(childPath)
				if err != nil {
					continue
				}
				if cm.Mode()&os.ModeSymlink != 0 {
					diagnostics = append(diagnostics, skillDiag(
						definitions.SkillDiagnosticWarning,
						"symlink-skipped",
						fmt.Sprintf("Skipped symlink during skill discovery: '%s'.", childPath),
						childPath,
						"",
					))
					continue
				}
				if cm.IsDir() {
					if _, ignored := ignoreSet[name]; !ignored {
						nextRel := make([]string, len(cur.relParts)+1)
						copy(nextRel, cur.relParts)
						nextRel[len(cur.relParts)] = name
						stack = append(stack, scanFrame{dir: childPath, relParts: nextRel, depth: cur.depth + 1})
					}
				}
			}
		}
	}

	sortedIDs := slices.Sorted(maps.Keys(skillsByID))
	skills := make([]definitions.DiscoveredSkill, 0, len(sortedIDs))
	for _, id := range sortedIDs {
		skills = append(skills, skillsByID[id])
	}
	return &definitions.SkillDiscoveryResult{
		Skills:      skills,
		Diagnostics: diagnostics,
	}, nil
}
