package tools

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ProjectedToolResult is the model-visible bounded projection of a tool result, carrying
// the receipt text, optional p1.<sha256> continuation descriptor when truncated, and optional
// persisted multimodal content parts when ToModelParts was invoked.
type ProjectedToolResult struct {
	Content      string
	Continuation *records.CallContinuation
	Parts        []records.StoredMessagePart
}

type toolTruncationEnvelope struct {
	ArtifactRef string `json:"artifactRef"`
	Truncated   bool   `json:"truncated"`
	TotalBytes  int    `json:"totalBytes"`
	NextOffset  int    `json:"nextOffset"`
	Preview     string `json:"preview"`
	Hint        string `json:"hint"`
}

func charBoundariesUpTo(s string, maxBytes int) []int {
	capHint := min(len(s), maxBytes) + 1
	if capHint < 1 {
		capHint = 1
	}
	out := make([]int, 1, capHint)
	out[0] = 0
	for i := 0; i < len(s); {
		_, size := utf8.DecodeRuneInString(s[i:])
		end := i + size
		if end > maxBytes {
			break
		}
		out = append(out, end)
		i = end
	}
	return out
}

func buildToolTruncationEnvelope(p1 string, totalBytes int, preview string, hintLimit int) (string, error) {
	nextOffset := len(preview)
	env := toolTruncationEnvelope{
		ArtifactRef: p1,
		Truncated:   true,
		TotalBytes:  totalBytes,
		NextOffset:  nextOffset,
		Preview:     preview,
		Hint: fmt.Sprintf(
			`Call read_artifact({"artifactRef":"%s","offset":%d,"limit":%d}) to read the rest.`,
			p1,
			nextOffset,
			hintLimit,
		),
	}
	raw, err := util.MarshalNoEscape(env)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func boundDisplayText(
	rendered string,
	sessionID string,
	callRef string,
	kind string,
	artifactsDir string,
	textLimit int,
	hintLimit int,
) (string, *records.CallContinuation, error) {
	textLimit = max(textLimit, definitions.MinBatchPerCallOutputBytes)
	hintLimit = max(hintLimit, definitions.MinBatchPerCallOutputBytes)

	if util.SerializedInnerJSONBytes(rendered) <= textLimit {
		return rendered, nil, nil
	}

	cont, err := AddressDisplayWithKind(artifactsDir, sessionID, callRef, kind, rendered)
	if err != nil {
		return "", nil, err
	}
	totalBytes := len(rendered)

	boundaries := charBoundariesUpTo(rendered, textLimit)
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		end := boundaries[mid]
		env, encErr := buildToolTruncationEnvelope(cont.P1, totalBytes, rendered[:end], hintLimit)
		if encErr == nil && util.SerializedInnerJSONBytes(env) <= textLimit {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	bestEnd := 0
	if lo > 0 {
		bestEnd = boundaries[lo-1]
	}
	envelope, err := buildToolTruncationEnvelope(cont.P1, totalBytes, rendered[:bestEnd], hintLimit)
	if err != nil {
		return "", nil, err
	}
	return envelope, &cont, nil
}

func isolatedJSONSnapshot(rawResult any) (any, error) {
	rawBytes, err := util.CanonicalJSONBytes(rawResult)
	if err != nil {
		return nil, errors.NewService("invalid-tool-projection", 400, "tool result is not valid JSON", nil).WithCause(err)
	}
	snapshot, err := util.DecodeStrictJSON(rawBytes)
	if err != nil {
		return nil, errors.NewService("invalid-tool-projection", 400, "tool result is not valid JSON", nil).WithCause(err)
	}
	return snapshot, nil
}

// ProjectToolResult projects rawResult into a bounded model-visible tool receipt:
//   - If tool.ToModelParts is set, validates and persists every image part (<= 8 KiB inline,
//     > 8 KiB CAS .bin) and halves the text budget (`max(1024, effectiveLimit/2)`) while
//     advertising `"limit": effectiveLimit` in any truncation hint and preserving all images.
//   - Otherwise runs tool.ToModel (kind="projection") or default string / canonical JSON
//     projection (kind="evidence").
//   - Gates on util.SerializedInnerJSONBytes <= textLimit; on overflow offloads full UTF-8
//     display text via AddressDisplayWithKind and returns bounded preview JSON carrying the
//     `p1.<sha256>` continuation handle and `"limit": effectiveLimit`.
func ProjectToolResult(
	tool *definitions.ToolDefinition,
	rawResult any,
	effectiveLimit int,
	artifactsDir string,
	sessionID string,
	callRef string,
) (ProjectedToolResult, error) {
	if effectiveLimit <= 0 {
		effectiveLimit = definitions.DefaultFallbackToolOutputBytes
	}
	effectiveLimit = max(effectiveLimit, definitions.MinBatchPerCallOutputBytes)

	if tool != nil && tool.ToModelParts != nil {
		copyVal, err := isolatedJSONSnapshot(rawResult)
		if err != nil {
			return ProjectedToolResult{}, err
		}
		var (
			declaredParts []definitions.ContentPart
			projPanicErr  error
		)
		func() {
			defer func() {
				if r := recover(); r != nil {
					projPanicErr = errors.NewService("invalid-tool-projection", 500, fmt.Sprintf("tool %q ToModelParts panicked: %v", tool.Name, r), nil)
				}
			}()
			declaredParts = tool.ToModelParts(copyVal)
		}()
		if projPanicErr != nil {
			return ProjectedToolResult{}, projPanicErr
		}
		rawPartsOut := make([]records.StoredMessagePart, 0, len(declaredParts))
		var textSegments []string
		type indexedImage struct {
			idx  int
			part records.StoredMessagePart
		}
		var imageParts []indexedImage
		firstTextPos := -1

		for idx, item := range declaredParts {
			switch item.Type {
			case "text":
				if firstTextPos < 0 {
					firstTextPos = idx
				}
				textSegments = append(textSegments, item.Text)
				rawPartsOut = append(rawPartsOut, records.StoredMessagePart{
					Type: "text",
					Text: item.Text,
				})
			case "image":
				persisted, err := PersistImagePart(artifactsDir, item)
				if err != nil {
					return ProjectedToolResult{}, err
				}
				imageParts = append(imageParts, indexedImage{idx: idx, part: persisted})
				rawPartsOut = append(rawPartsOut, persisted)
			default:
				return ProjectedToolResult{}, errors.NewService(
					"invalid-tool-result",
					400,
					"unknown content part type",
					map[string]any{"field": "parts", "type": item.Type},
				)
			}
		}

		joined := strings.Join(textSegments, "\n")
		hasParts := len(rawPartsOut) > 0
		textLimit := effectiveLimit
		if hasParts {
			textLimit = max(definitions.MinBatchPerCallOutputBytes, effectiveLimit/2)
		}

		if util.SerializedInnerJSONBytes(joined) <= textLimit {
			var outParts []records.StoredMessagePart
			if hasParts {
				outParts = rawPartsOut
			}
			return ProjectedToolResult{
				Content: joined,
				Parts:   outParts,
			}, nil
		}

		boundedText, cont, err := boundDisplayText(
			joined,
			sessionID,
			callRef,
			"projection",
			artifactsDir,
			textLimit,
			effectiveLimit,
		)
		if err != nil {
			return ProjectedToolResult{}, err
		}

		// Preserve ALL image parts alongside the single bounded UTF-8 text preview part.
		boundedParts := make([]records.StoredMessagePart, 0, len(imageParts)+1)
		textPos := max(0, firstTextPos)
		insertedText := false
		for _, img := range imageParts {
			if !insertedText && img.idx >= textPos {
				boundedParts = append(boundedParts, records.StoredMessagePart{
					Type: "text",
					Text: boundedText,
				})
				insertedText = true
			}
			boundedParts = append(boundedParts, img.part)
		}
		if !insertedText {
			boundedParts = append(boundedParts, records.StoredMessagePart{
				Type: "text",
				Text: boundedText,
			})
		}

		return ProjectedToolResult{
			Content:      boundedText,
			Continuation: cont,
			Parts:        boundedParts,
		}, nil
	}

	var rendered string
	var kind string
	if tool != nil && tool.ToModel != nil {
		copyVal, err := isolatedJSONSnapshot(rawResult)
		if err != nil {
			return ProjectedToolResult{}, err
		}
		var projPanicErr error
		func() {
			defer func() {
				if r := recover(); r != nil {
					projPanicErr = errors.NewService("invalid-tool-projection", 500, fmt.Sprintf("tool %q ToModel panicked: %v", tool.Name, r), nil)
				}
			}()
			rendered = tool.ToModel(copyVal)
		}()
		if projPanicErr != nil {
			return ProjectedToolResult{}, projPanicErr
		}
		kind = "projection"
	} else if s, ok := rawResult.(string); ok {
		rendered = s
		kind = "evidence"
	} else {
		rawBytes, err := util.CanonicalJSONBytes(rawResult)
		if err != nil {
			return ProjectedToolResult{}, errors.NewService("invalid-tool-projection", 400, "tool result is not valid JSON", nil).WithCause(err)
		}
		rendered = string(rawBytes)
		kind = "evidence"
	}

	content, cont, err := boundDisplayText(
		rendered,
		sessionID,
		callRef,
		kind,
		artifactsDir,
		effectiveLimit,
		effectiveLimit,
	)
	if err != nil {
		return ProjectedToolResult{}, err
	}
	return ProjectedToolResult{
		Content:      content,
		Continuation: cont,
	}, nil
}

func buildSkillOverflowEnvelope(
	id string,
	name string,
	description string,
	compatibility *string,
	resources []string,
	resourcesTruncated bool,
	p1 string,
	totalBytes int,
	preview string,
	effectiveLimit int,
) (map[string]any, string, error) {
	nextOffset := len(preview)
	obj := map[string]any{
		"id":          id,
		"name":        name,
		"description": description,
		"truncated":   true,
		"artifactRef": p1,
		"totalBytes":  totalBytes,
		"nextOffset":  nextOffset,
		"preview":     preview,
		"hint": fmt.Sprintf(
			`Call read_artifact({"artifactRef":"%s","offset":%d,"limit":%d}) to read the rest of this skill.`,
			p1,
			nextOffset,
			effectiveLimit,
		),
	}
	if compatibility != nil {
		obj["compatibility"] = *compatibility
	}
	if len(resources) > 0 || resourcesTruncated {
		if resources == nil {
			resources = []string{}
		}
		obj["resources"] = resources
	}
	if resourcesTruncated {
		obj["resourcesTruncated"] = true
	}
	raw, err := util.MarshalNoEscape(obj)
	if err != nil {
		return nil, "", err
	}
	return obj, string(raw), nil
}

func truncateStringPrefixToFit(text string, fits func(string) bool) string {
	if fits(text) {
		return text
	}
	if !fits("") {
		return ""
	}
	boundaries := charBoundariesUpTo(text, len(text))
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if fits(text[:boundaries[mid]]) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return ""
	}
	return text[:boundaries[lo-1]]
}

// FormatSkillOverflowReceipt formats an unconditionally bounded load_skill overflow receipt
// (`util.SerializedInnerJSONBytes(receiptJSON) <= effectiveLimit`), persisting the full raw
// UTF-8 skill body via AddressDisplayWithKind and progressively shrinking resources,
// compatibility, description, and name on valid UTF-8 code-point boundaries to preserve
// `>= min(512, effectiveLimit/4)` bytes for preview whenever possible.
func FormatSkillOverflowReceipt(
	entry *surface.NormalizedSkill,
	body string,
	sessionID string,
	callRef string,
	artifactsDir string,
	effectiveLimit int,
) (receiptJSON string, preview map[string]any, continuation records.CallContinuation, err error) {
	if entry == nil {
		return "", nil, records.CallContinuation{}, errors.NewService("skill-not-found", 404, "", nil)
	}
	if effectiveLimit <= 0 {
		effectiveLimit = definitions.DefaultFallbackToolOutputBytes
	}
	effectiveLimit = max(effectiveLimit, definitions.MinBatchPerCallOutputBytes)

	cont, err := AddressDisplayWithKind(artifactsDir, sessionID, callRef, "projection", body)
	if err != nil {
		return "", nil, records.CallContinuation{}, err
	}
	totalBytes := len(body)

	allResources := make([]string, len(entry.Resources))
	for i, r := range entry.Resources {
		allResources[i] = r.Path
	}
	chosenResources := allResources
	resourcesTruncated := false
	name := entry.Name
	description := entry.Description
	var compatibility *string
	if entry.Compatibility != "" {
		c := entry.Compatibility
		compatibility = &c
	}

	minPreviewBudget := min(512, effectiveLimit/4)
	desiredBaseLimit := max(0, effectiveLimit-minPreviewBudget)

	envBaseLen := func(nm, desc string, compat *string, res []string, resTrunc bool) int {
		_, encoded, encErr := buildSkillOverflowEnvelope(
			entry.ID, nm, desc, compat, res, resTrunc, cont.P1, totalBytes, "", effectiveLimit,
		)
		if encErr != nil {
			return effectiveLimit + 1
		}
		return util.SerializedInnerJSONBytes(encoded)
	}

	// Stage 1: Shrink resources (setting resourcesTruncated: true).
	if len(allResources) > 0 && envBaseLen(name, description, compatibility, chosenResources, false) > desiredBaseLimit {
		resourcesTruncated = true
		lo, hi := 0, len(allResources)
		for lo < hi {
			mid := lo + (hi-lo+1)/2
			if envBaseLen(name, description, compatibility, allResources[:mid], true) <= desiredBaseLimit {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		chosenResources = allResources[:lo]
	}

	// Stage 2: Truncate compatibility along UTF-8 rune boundaries.
	if compatibility != nil && envBaseLen(name, description, compatibility, chosenResources, resourcesTruncated) > desiredBaseLimit {
		shrunk := truncateStringPrefixToFit(*compatibility, func(cand string) bool {
			c := cand
			return envBaseLen(name, description, &c, chosenResources, resourcesTruncated) <= desiredBaseLimit
		})
		compatibility = &shrunk
	}

	// Stage 3: Truncate description along UTF-8 rune boundaries.
	if envBaseLen(name, description, compatibility, chosenResources, resourcesTruncated) > desiredBaseLimit {
		description = truncateStringPrefixToFit(description, func(cand string) bool {
			return envBaseLen(name, cand, compatibility, chosenResources, resourcesTruncated) <= desiredBaseLimit
		})
	}

	// Stage 4: Truncate name along UTF-8 rune boundaries if still above budget.
	if envBaseLen(name, description, compatibility, chosenResources, resourcesTruncated) > desiredBaseLimit {
		name = truncateStringPrefixToFit(name, func(cand string) bool {
			return envBaseLen(cand, description, compatibility, chosenResources, resourcesTruncated) <= desiredBaseLimit
		})
	}

	boundaries := charBoundariesUpTo(body, effectiveLimit)
	lo, hi := 0, len(boundaries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		end := boundaries[mid]
		_, encoded, encErr := buildSkillOverflowEnvelope(
			entry.ID, name, description, compatibility, chosenResources, resourcesTruncated,
			cont.P1, totalBytes, body[:end], effectiveLimit,
		)
		if encErr == nil && util.SerializedInnerJSONBytes(encoded) <= effectiveLimit {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	bestEnd := 0
	if lo > 0 {
		bestEnd = boundaries[lo-1]
	}
	previewObj, encoded, err := buildSkillOverflowEnvelope(
		entry.ID, name, description, compatibility, chosenResources, resourcesTruncated,
		cont.P1, totalBytes, body[:bestEnd], effectiveLimit,
	)
	if err != nil {
		return "", nil, records.CallContinuation{}, err
	}
	return encoded, previewObj, cont, nil
}
