// Package estimate provides protocol-aware static input token estimation over neutral
// ModelRequests (Layer 2, subRank 3).
//
// Enforces the strict L2 intra-layer DAG:
// projection -> wire -> {chat, responses, anthropic} -> estimate.
// Uniformly strips live image payloads across all 3 protocols, computes conservative
// tile-based vision token costs, and delegates wire encoding to the effective protocol adapter.
package estimate

import (
	"maps"

	"github.com/LordCasser/solaris-agent/go/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/internal/llm/anthropic"
	"github.com/LordCasser/solaris-agent/go/internal/llm/chat"
	"github.com/LordCasser/solaris-agent/go/internal/llm/projection"
	"github.com/LordCasser/solaris-agent/go/internal/llm/responses"
	"github.com/LordCasser/solaris-agent/go/internal/llm/wire"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

// DefaultVisionFallbackTokens is the conservative fallback vision token estimate used
// when a live image part lacks positive pixel dimensions (`width`, `height`).
const DefaultVisionFallbackTokens uint64 = 1_600

// EstimateImagePartTokens computes the conservative tile-based vision token estimate
// for one live image part (never inflated by base64 string byte count):
//
//	w > 0 && h > 0 ? min(2560, max(255, ceil(w/512)*ceil(h/512)*170 + 85)) : 1600
func EstimateImagePartTokens(part map[string]any) uint64 {
	if part == nil {
		return DefaultVisionFallbackTokens
	}
	w, okW := util.ParseSafeNonNegInt(part["width"])
	h, okH := util.ParseSafeNonNegInt(part["height"])
	if okW && okH && w > 0 && h > 0 {
		wTiles := (w-1)/512 + 1
		hTiles := (h-1)/512 + 1
		tiles := satMul(wTiles, hTiles)
		raw := satAdd(satMul(tiles, 170), 85)
		return min(2_560, max(255, raw))
	}
	return DefaultVisionFallbackTokens
}

func satMul(a, b uint64) uint64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > ^uint64(0)/b {
		return ^uint64(0)
	}
	return a * b
}

func satAdd(a, b uint64) uint64 {
	if a > ^uint64(0)-b {
		return ^uint64(0)
	}
	return a + b
}

func stripLiveImagesFromMessages(messages []map[string]any) ([]map[string]any, uint64) {
	var visionTokens uint64
	hasImages := false
	for _, msg := range messages {
		for _, p := range projection.ExtractParts(msg) {
			if _, _, ok := projection.LiveImagePart(p); ok {
				hasImages = true
				visionTokens = satAdd(visionTokens, EstimateImagePartTokens(p))
			}
		}
	}
	if !hasImages {
		return messages, 0
	}
	stripped := make([]map[string]any, len(messages))
	for i, msg := range messages {
		if !projection.HasLiveImagePart(msg) {
			stripped[i] = msg
			continue
		}
		cloned := maps.Clone(msg)
		parts := projection.ExtractParts(msg)
		nonImage := make([]map[string]any, 0, len(parts))
		for _, p := range parts {
			if _, _, ok := projection.LiveImagePart(p); !ok {
				nonImage = append(nonImage, p)
			}
		}
		if len(nonImage) == 0 {
			delete(cloned, "parts")
		} else {
			cloned["parts"] = nonImage
		}
		stripped[i] = cloned
	}
	return stripped, visionTokens
}

func resolveProtocolType(req wire.ModelRequest) string {
	eff := definitions.ResolveEffectiveProvider(req.Provider, req.Entry)
	if t := projection.StringField(eff, "type"); t != "" {
		return t
	}
	return "chat-completions"
}

// EstimateInputTokens computes the protocol-aware static input token estimate for req:
//  1. Sums conservative tile-based vision tokens for all valid live image parts and strips
//     their base64 payloads uniformly across all 3 protocols.
//  2. Delegates wire encoding to chat.BuildWireInput / responses.BuildWireBody / anthropic.BuildWireBody
//     so protocol-specific wire overhead (e.g. OpenAI Responses `reasoningSummary` and Anthropic blocks)
//     is accurately accounted for.
//  3. Returns `ceil(utf8Bytes(encodedJSON) / 3) + sum(imageTokens)`.
func EstimateInputTokens(req wire.ModelRequest) (uint64, error) {
	strippedMsgs, visionTokens := stripLiveImagesFromMessages(req.Messages)
	effectiveReq := req
	effectiveReq.Messages = strippedMsgs

	var encoded map[string]any
	var err error
	switch resolveProtocolType(effectiveReq) {
	case "openai-responses":
		encoded, err = responses.BuildWireBody(effectiveReq)
	case "anthropic-messages":
		encoded, err = anthropic.BuildWireBody(effectiveReq)
	default:
		encoded = chat.BuildWireInput(effectiveReq)
	}
	if err != nil {
		return 0, err
	}

	rawJSON, err := util.MarshalNoEscape(encoded)
	if err != nil {
		return 0, err
	}
	textTokens := (uint64(len(rawJSON)) + 2) / 3
	return satAdd(textTokens, visionTokens), nil
}
