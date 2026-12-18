package storage

import (
	"bytes"
	stderrors "errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// InlineBodyBytes is the byte threshold above which request.result.blocks are externalized
// into content-addressed <artifactsDir>/<sha256>.json files.
const InlineBodyBytes = 8192

func corruptSessionError() error {
	return errors.NewService("corrupt-session", 503, "", nil)
}

func artifactUnavailableError(artifactRef string) error {
	details := map[string]any{}
	if artifactRef != "" {
		details["artifactRef"] = artifactRef
	}
	return errors.NewService("artifact-unavailable", 503, "", details)
}

func normalizeArtifactExt(ext string) (string, bool) {
	if ext == "" || strings.ContainsAny(ext, `/\`+"\x00 \t\r\n") || strings.Contains(ext, "..") {
		return "", false
	}
	if !strings.HasPrefix(ext, ".") {
		ext = "." + ext
	}
	if len(ext) <= 1 || strings.HasSuffix(ext, ".") {
		return "", false
	}
	return ext, true
}

// WriteVerifiedArtifact atomically writes data to `<artifactsDir>/<sha256><ext>` using
// exclusive temp file creation, Write, Sync, explicit Close BEFORE os.Rename (Windows-safe),
// and Unix SyncDir. Rejects symlinked directories or targets and verifies existing content.
func WriteVerifiedArtifact(artifactsDir, ext string, data []byte) (string, error) {
	normExt, ok := normalizeArtifactExt(ext)
	if !ok || strings.TrimSpace(artifactsDir) == "" {
		return "", storageFailedError(nil)
	}
	hash := util.SHA256Hex(data)
	target := filepath.Join(artifactsDir, hash+normExt)

	if err := os.MkdirAll(artifactsDir, 0o755); err != nil {
		return "", storageFailedError(err)
	}
	parentDir := filepath.Dir(artifactsDir)
	if parentDir != "" && parentDir != artifactsDir {
		_ = SyncDir(parentDir)
	}

	dirInfo, err := os.Lstat(artifactsDir)
	if err != nil || dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return "", storageFailedError(err)
	}

	if info, statErr := os.Lstat(target); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return "", storageFailedError(nil)
		}
		existing, readErr := os.ReadFile(target)
		if readErr != nil || len(existing) != len(data) || util.SHA256Hex(existing) != hash {
			return "", storageFailedError(readErr)
		}
		_ = SyncDir(artifactsDir)
		return hash, nil
	} else if !stderrors.Is(statErr, os.ErrNotExist) {
		return "", storageFailedError(statErr)
	}

	tmpPath, f, err := createArtifactTempFile(artifactsDir, hash)
	if err != nil {
		return "", storageFailedError(err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeAllAndSyncClose(f, data); err != nil {
		return "", storageFailedError(err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return "", storageFailedError(err)
	}
	cleanup = false
	if err := SyncDir(artifactsDir); err != nil {
		return "", storageFailedError(err)
	}
	return hash, nil
}

func createArtifactTempFile(dir, hash string) (string, *os.File, error) {
	pid := os.Getpid()
	for suffix := range 1024 {
		tmpPath := filepath.Join(dir, fmt.Sprintf(".art-%s-%d-%d.tmp", hash, pid, suffix))
		f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			return tmpPath, f, nil
		}
		if stderrors.Is(err, os.ErrExist) {
			continue
		}
		return "", nil, err
	}
	return "", nil, stderrors.New("no available temporary artifact file")
}

func writeAllAndSyncClose(f *os.File, data []byte) error {
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// ReadVerifiedArtifactFile reads `<artifactsDir>/<filename>` with strict symlink rejection
// (on both artifactsDir and target), regular-file + os.SameFile check, and full-file SHA-256
// verification BEFORE returning bytes. Fails with 503 artifact-unavailable on any violation.
func ReadVerifiedArtifactFile(artifactsDir, filename, expectedSHA256, errArtifactRef string) ([]byte, error) {
	refForErr := errArtifactRef
	if refForErr == "" {
		refForErr = expectedSHA256
	}
	if !util.IsValidArtifactRef(expectedSHA256) ||
		filename == "" ||
		strings.ContainsAny(filename, `/\`+"\x00") ||
		filename == "." || filename == ".." {
		return nil, artifactUnavailableError(refForErr)
	}

	dirInfo, err := os.Lstat(artifactsDir)
	if err != nil || dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return nil, artifactUnavailableError(refForErr)
	}

	target := filepath.Join(artifactsDir, filename)
	lstatInfo, err := os.Lstat(target)
	if err != nil || lstatInfo.Mode()&os.ModeSymlink != 0 || !lstatInfo.Mode().IsRegular() {
		return nil, artifactUnavailableError(refForErr)
	}

	f, err := openReadOnlyShared(target)
	if err != nil {
		return nil, artifactUnavailableError(refForErr)
	}
	defer f.Close()

	openedInfo, err := f.Stat()
	if err != nil || !openedInfo.Mode().IsRegular() || !os.SameFile(lstatInfo, openedInfo) {
		return nil, artifactUnavailableError(refForErr)
	}

	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, artifactUnavailableError(refForErr)
	}
	if util.SHA256Hex(raw) != expectedSHA256 {
		return nil, artifactUnavailableError(refForErr)
	}
	return raw, nil
}

// ReadVerifiedArtifact reads and SHA-256-verifies `<artifactsDir>/<sha256Hex><ext>`,
// rejecting symlinks and returning 503 artifact-unavailable on any missing or tampered file.
func ReadVerifiedArtifact(artifactsDir, sha256Hex, ext string) ([]byte, error) {
	normExt, ok := normalizeArtifactExt(ext)
	if !ok {
		return nil, artifactUnavailableError(sha256Hex)
	}
	return ReadVerifiedArtifactFile(artifactsDir, sha256Hex+normExt, sha256Hex, sha256Hex)
}

// ValidateContentBlock strictly validates a persisted model response content block map.
// Allows `type: "text"` (exact keys `type`, `text`) and `type: "reasoning"` (optional non-empty
// `signature`, `redactedData`, `encryptedContent`, `reasoningId`, `reasoningSummary`, and strict
// `reasoningFormat` `"content" | "summary"`). Violations return 503 corrupt-session.
func ValidateContentBlock(block map[string]any) error {
	if block == nil {
		return corruptSessionError()
	}
	if _, ok := block["text"].(string); !ok {
		return corruptSessionError()
	}
	kind, ok := block["type"].(string)
	if !ok {
		return corruptSessionError()
	}
	switch kind {
	case "text":
		if len(block) != 2 {
			return corruptSessionError()
		}
		return nil
	case "reasoning":
		for k, v := range block {
			switch k {
			case "type", "text":
			case "signature", "redactedData", "encryptedContent", "reasoningId", "reasoningSummary":
				s, ok := v.(string)
				if !ok || s == "" {
					return corruptSessionError()
				}
			case "reasoningFormat":
				s, ok := v.(string)
				if !ok || (s != records.ReasoningFormatContent && s != records.ReasoningFormatSummary) {
					return corruptSessionError()
				}
			default:
				return corruptSessionError()
			}
		}
		return nil
	default:
		return corruptSessionError()
	}
}

// ReadRequestResult performs O(1) shallow hydration of `request:<requestRef>.result`
// (at most 1 journal line pread + 1 external resultBody artifact, NEVER expanding request.messages).
func ReadRequestResult(j *Journal, requestRef string) (map[string]any, error) {
	if j == nil {
		return nil, corruptSessionError()
	}
	_, _, res, err := j.ReadRequestResultWithOwner(requestRef, nil)
	return res, err
}

// ==================== Internal Response Deduplication & Shallow Hydration ====================

func exactObjectFields(val any, fields []string) (map[string]any, error) {
	obj, ok := val.(map[string]any)
	if !ok || obj == nil || len(obj) != len(fields) {
		return nil, corruptSessionError()
	}
	for _, f := range fields {
		if _, exists := obj[f]; !exists {
			return nil, corruptSessionError()
		}
	}
	return obj, nil
}

func blocksText(blocks any) (string, error) {
	arr, ok := blocks.([]any)
	if !ok {
		return "", corruptSessionError()
	}
	var sb strings.Builder
	for _, item := range arr {
		blk, ok := item.(map[string]any)
		if !ok {
			return "", corruptSessionError()
		}
		if err := ValidateContentBlock(blk); err != nil {
			return "", err
		}
		if blk["type"] == "text" {
			sb.WriteString(blk["text"].(string))
		}
	}
	return sb.String(), nil
}

func validateResult(result any) error {
	obj, err := exactObjectFields(result, []string{"text", "blocks", "stop"})
	if err != nil {
		return err
	}
	stop, ok := obj["stop"].(string)
	if !ok || (stop != "stop" && stop != "tools" && stop != "length") {
		return corruptSessionError()
	}
	text, ok := obj["text"].(string)
	if !ok {
		return corruptSessionError()
	}
	expectedText, err := blocksText(obj["blocks"])
	if err != nil {
		return err
	}
	if text != expectedText {
		return corruptSessionError()
	}
	return nil
}

func requestRefFromKeyAndValue(id string, value map[string]any) (string, error) {
	ref, ok := strings.CutPrefix(id, records.RequestPrefix)
	if !ok || ref == "" {
		return "", corruptSessionError()
	}
	if rawRef, exists := value["requestRef"]; exists {
		s, ok := rawRef.(string)
		if !ok || s != ref {
			return "", corruptSessionError()
		}
	}
	return ref, nil
}

func resolveArtifactsDir(journalPath, explicitArtifactsDir string) string {
	if explicitArtifactsDir != "" {
		return explicitArtifactsDir
	}
	base := filepath.Base(journalPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	return filepath.Join(filepath.Dir(journalPath), stem+".artifacts")
}

func writeResponseBody(journalPath, artifactsDir string, body []byte) (map[string]any, error) {
	dir := resolveArtifactsDir(journalPath, artifactsDir)
	hash, err := WriteVerifiedArtifact(dir, ".json", body)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"artifactRef": hash,
		"bytes":       uint64(len(body)),
	}, nil
}

func readResponseBody(journalPath, artifactsDir string, descriptor any) ([]any, error) {
	obj, err := exactObjectFields(descriptor, []string{"artifactRef", "bytes"})
	if err != nil {
		return nil, err
	}
	hash, ok := obj["artifactRef"].(string)
	if !ok || !util.IsValidArtifactRef(hash) {
		return nil, corruptSessionError()
	}
	sizeBytes, ok := util.ParseSafeNonNegInt(obj["bytes"])
	if !ok {
		return nil, corruptSessionError()
	}
	dir := resolveArtifactsDir(journalPath, artifactsDir)
	body, err := ReadVerifiedArtifact(dir, hash, ".json")
	if err != nil {
		return nil, corruptSessionError()
	}
	if uint64(len(body)) != sizeBytes {
		return nil, corruptSessionError()
	}
	decoded, err := util.DecodeStrictJSON(body)
	if err != nil {
		return nil, corruptSessionError()
	}
	bodyObj, err := exactObjectFields(decoded, []string{"blocks"})
	if err != nil {
		return nil, corruptSessionError()
	}
	if _, err := blocksText(bodyObj["blocks"]); err != nil {
		return nil, err
	}
	blocks, ok := bodyObj["blocks"].([]any)
	if !ok {
		return nil, corruptSessionError()
	}
	return blocks, nil
}

func decodeRequestResultShallow(id string, value any, journalPath, artifactsDir string) (map[string]any, error) {
	obj, ok := value.(map[string]any)
	if !ok || obj == nil {
		return nil, corruptSessionError()
	}
	if _, err := requestRefFromKeyAndValue(id, obj); err != nil {
		return nil, err
	}
	resultRaw, hasResult := obj["result"]
	if !hasResult || resultRaw == nil {
		return nil, corruptSessionError()
	}
	var blocks any
	if descriptor, hasBody := obj["resultBody"]; hasBody {
		resultObj, err := exactObjectFields(resultRaw, []string{"stop"})
		if err != nil {
			return nil, err
		}
		blocksSlice, err := readResponseBody(journalPath, artifactsDir, descriptor)
		if err != nil {
			return nil, err
		}
		blocks = blocksSlice
		resultRaw = resultObj
	} else {
		resultObj, err := exactObjectFields(resultRaw, []string{"blocks", "stop"})
		if err != nil {
			return nil, err
		}
		blocks = util.DeepCloneJSON(resultObj["blocks"])
		resultRaw = resultObj
	}
	resultObj := resultRaw.(map[string]any)
	text, err := blocksText(blocks)
	if err != nil {
		return nil, err
	}
	hydrated := map[string]any{
		"text":   text,
		"blocks": blocks,
		"stop":   resultObj["stop"],
	}
	if err := validateResult(hydrated); err != nil {
		return nil, err
	}
	return hydrated, nil
}

func hydrateSingleMessageShallow(id string, rawMsg map[string]any, reqOwnerCID string, result map[string]any) (map[string]any, error) {
	cid, parsedIdx, ok := records.ParseMessageKey(id)
	if !ok || rawMsg == nil {
		return nil, corruptSessionError()
	}
	idx, ok := util.ParseSafeNonNegInt(rawMsg["index"])
	if !ok || idx != parsedIdx {
		return nil, corruptSessionError()
	}
	if ref, ok := rawMsg["responseRef"].(string); !ok || ref == "" {
		return nil, corruptSessionError()
	}
	if rawMsg["role"] != "assistant" || reqOwnerCID != cid {
		return nil, corruptSessionError()
	}
	if _, hasContent := rawMsg["content"]; hasContent {
		return nil, corruptSessionError()
	}
	if _, hasBlocks := rawMsg["blocks"]; hasBlocks {
		return nil, corruptSessionError()
	}
	if err := validateResult(result); err != nil {
		return nil, err
	}
	out := maps.Clone(rawMsg)
	out["content"] = result["text"]
	out["blocks"] = util.DeepCloneJSON(result["blocks"])
	return out, nil
}

func hydrateSingleTurnShallow(id string, rawTurn map[string]any, reqOwnerCID, reqOwnerTID string, result map[string]any) (map[string]any, error) {
	cid, tid, ok := records.ParseTurnKey(id)
	if !ok || rawTurn == nil {
		return nil, corruptSessionError()
	}
	if ref, ok := rawTurn["responseRef"].(string); !ok || ref == "" {
		return nil, corruptSessionError()
	}
	if rawTurn["turnId"] != tid || rawTurn["conversationId"] != cid || rawTurn["status"] != "completed" {
		return nil, corruptSessionError()
	}
	if reqOwnerCID != cid || reqOwnerTID != tid {
		return nil, corruptSessionError()
	}
	if _, hasOut := rawTurn["output"]; hasOut {
		return nil, corruptSessionError()
	}
	if err := validateResult(result); err != nil {
		return nil, err
	}
	stop, _ := result["stop"].(string)
	if stop != "stop" && stop != "length" {
		return nil, corruptSessionError()
	}
	out := maps.Clone(rawTurn)
	out["output"] = result["text"]
	return out, nil
}

func hydrateSingleAttemptShallow(id string, rawAtt map[string]any, result map[string]any) (map[string]any, error) {
	key, ok := strings.CutPrefix(id, records.AttemptPrefix)
	if !ok || rawAtt == nil {
		return nil, corruptSessionError()
	}
	num, ok := util.ParseSafeNonNegInt(rawAtt["number"])
	if !ok || num < 1 {
		return nil, corruptSessionError()
	}
	reference := key
	if colon := strings.LastIndexByte(key, ':'); colon >= 0 {
		ordinal := key[colon+1:]
		if _, err := strconv.ParseUint(ordinal, 10, 64); err == nil {
			if ordinal != strconv.FormatUint(num, 10) {
				return nil, corruptSessionError()
			}
			reference = key[:colon]
		}
	}
	if reference == "" || rawAtt["responseRef"] != reference || rawAtt["status"] != "succeeded" {
		return nil, corruptSessionError()
	}
	if rr, exists := rawAtt["requestRef"]; exists && rr != reference {
		return nil, corruptSessionError()
	}
	if _, hasText := rawAtt["text"]; hasText {
		return nil, corruptSessionError()
	}
	if _, hasBlocks := rawAtt["blocks"]; hasBlocks {
		return nil, corruptSessionError()
	}
	if !jsonValuesEqual(rawAtt["stop"], result["stop"]) {
		return nil, corruptSessionError()
	}
	if err := validateResult(result); err != nil {
		return nil, err
	}
	out := maps.Clone(rawAtt)
	out["text"] = result["text"]
	out["blocks"] = util.DeepCloneJSON(result["blocks"])
	return out, nil
}

func buildCandidateMap(changes []Change, baseRecords map[string]any) map[string]any {
	cand := make(map[string]any, len(baseRecords)+len(changes))
	maps.Copy(cand, baseRecords)
	for _, ch := range changes {
		cand[ch.ID] = ch.Value
	}
	return cand
}

func attemptResultFromCandidate(id string, val map[string]any, cand map[string]any) (map[string]any, error) {
	key, ok := strings.CutPrefix(id, records.AttemptPrefix)
	if !ok || val == nil {
		return nil, corruptSessionError()
	}
	num, ok := util.ParseSafeNonNegInt(val["number"])
	if !ok || num < 1 {
		return nil, corruptSessionError()
	}
	reference := key
	if colon := strings.LastIndexByte(key, ':'); colon >= 0 {
		ordinal := key[colon+1:]
		if _, err := strconv.ParseUint(ordinal, 10, 64); err == nil {
			if ordinal != strconv.FormatUint(num, 10) {
				return nil, corruptSessionError()
			}
			reference = key[:colon]
		}
	}
	if reference == "" || val["responseRef"] != reference || val["status"] != "succeeded" {
		return nil, corruptSessionError()
	}
	if rr, exists := val["requestRef"]; exists && rr != reference {
		return nil, corruptSessionError()
	}
	reqKey := records.RequestPrefix + reference
	reqVal, ok := cand[reqKey].(map[string]any)
	if !ok || reqVal == nil {
		return nil, corruptSessionError()
	}
	if _, err := requestRefFromKeyAndValue(reqKey, reqVal); err != nil {
		return nil, err
	}
	res, ok := reqVal["result"].(map[string]any)
	if !ok {
		return nil, corruptSessionError()
	}
	if err := validateResult(res); err != nil {
		return nil, err
	}
	return res, nil
}

func turnResultFromCandidate(id string, val map[string]any, cand map[string]any) (map[string]any, error) {
	cid, tid, ok := records.ParseTurnKey(id)
	if !ok || val == nil {
		return nil, corruptSessionError()
	}
	ref, ok := val["responseRef"].(string)
	if !ok || ref == "" {
		return nil, corruptSessionError()
	}
	if val["turnId"] != tid || val["conversationId"] != cid || val["status"] != "completed" {
		return nil, corruptSessionError()
	}
	reqKey := records.RequestPrefix + ref
	reqVal, ok := cand[reqKey].(map[string]any)
	if !ok || reqVal == nil {
		return nil, corruptSessionError()
	}
	if _, err := requestRefFromKeyAndValue(reqKey, reqVal); err != nil {
		return nil, err
	}
	owner, ok := reqVal["owner"].(map[string]any)
	if !ok || owner["conversationId"] != cid || owner["turnId"] != tid {
		return nil, corruptSessionError()
	}
	res, ok := reqVal["result"].(map[string]any)
	if !ok {
		return nil, corruptSessionError()
	}
	if err := validateResult(res); err != nil {
		return nil, err
	}
	stop, _ := res["stop"].(string)
	if stop != "stop" && stop != "length" {
		return nil, corruptSessionError()
	}
	return res, nil
}

func messageResultFromCandidate(id string, val map[string]any, cand map[string]any) (map[string]any, error) {
	cid, parsedIdx, ok := records.ParseMessageKey(id)
	if !ok || val == nil {
		return nil, corruptSessionError()
	}
	idx, ok := util.ParseSafeNonNegInt(val["index"])
	if !ok || idx != parsedIdx {
		return nil, corruptSessionError()
	}
	ref, ok := val["responseRef"].(string)
	if !ok || ref == "" || val["role"] != "assistant" {
		return nil, corruptSessionError()
	}
	reqKey := records.RequestPrefix + ref
	reqVal, ok := cand[reqKey].(map[string]any)
	if !ok || reqVal == nil {
		return nil, corruptSessionError()
	}
	if _, err := requestRefFromKeyAndValue(reqKey, reqVal); err != nil {
		return nil, err
	}
	owner, ok := reqVal["owner"].(map[string]any)
	if !ok || owner["conversationId"] != cid {
		return nil, corruptSessionError()
	}
	res, ok := reqVal["result"].(map[string]any)
	if !ok {
		return nil, corruptSessionError()
	}
	if err := validateResult(res); err != nil {
		return nil, err
	}
	return res, nil
}

func validateMessageBody(msg, result map[string]any) error {
	if !jsonValuesEqual(msg["content"], result["text"]) || !jsonValuesEqual(msg["blocks"], result["blocks"]) {
		return corruptSessionError()
	}
	return nil
}

func payloadOriginal(reqVal, msg map[string]any, cand map[string]any) (map[string]any, map[string]any, error) {
	owner, ok := reqVal["owner"].(map[string]any)
	if !ok || owner == nil {
		return nil, nil, corruptSessionError()
	}
	cid, ok := owner["conversationId"].(string)
	if !ok || cid == "" || strings.Contains(cid, ":") {
		return nil, nil, corruptSessionError()
	}
	idx, ok := util.ParseSafeNonNegInt(msg["index"])
	if !ok {
		return nil, nil, corruptSessionError()
	}
	msgKey := records.MessageKey(cid, idx)
	res, err := messageResultFromCandidate(msgKey, msg, cand)
	if err != nil {
		return nil, nil, err
	}
	original, ok := cand[msgKey].(map[string]any)
	if !ok || original == nil {
		return nil, nil, corruptSessionError()
	}
	for k, v := range original {
		if k == "content" || k == "blocks" {
			continue
		}
		if !jsonValuesEqual(v, msg[k]) {
			return nil, nil, corruptSessionError()
		}
	}
	for k, v := range msg {
		if k == "content" || k == "blocks" {
			continue
		}
		if !jsonValuesEqual(original[k], v) {
			return nil, nil, corruptSessionError()
		}
	}
	if err := validateMessageBody(original, res); err != nil {
		return nil, nil, err
	}
	return original, res, nil
}

func encodeResponseChanges(changes []Change, refRecords map[string]any, journalPath, artifactsDir string) ([]Change, error) {
	cand := buildCandidateMap(changes, refRecords)

	// Pass 1: validate entire logical batch BEFORE writing any external body artifacts.
	for _, ch := range changes {
		valObj, isObj := ch.Value.(map[string]any)
		if !isObj || valObj == nil {
			continue
		}
		if strings.HasPrefix(ch.ID, records.RequestPrefix) {
			if _, hasBody := valObj["resultBody"]; hasBody {
				return nil, corruptSessionError()
			}
			if res, exists := valObj["result"]; exists && res != nil {
				if _, err := requestRefFromKeyAndValue(ch.ID, valObj); err != nil {
					return nil, err
				}
				if err := validateResult(res); err != nil {
					return nil, err
				}
			}
			if msgs, ok := valObj["messages"].([]any); ok {
				for _, m := range msgs {
					mObj, ok := m.(map[string]any)
					if !ok {
						continue
					}
					if _, hasRef := mObj["responseRef"]; !hasRef {
						continue
					}
					_, res, err := payloadOriginal(valObj, mObj, cand)
					if err != nil {
						return nil, err
					}
					if err := validateMessageBody(mObj, res); err != nil {
						return nil, err
					}
				}
			}
		}
		if _, _, ok := records.ParseTurnKey(ch.ID); ok {
			if _, hasRef := valObj["responseRef"]; hasRef {
				res, err := turnResultFromCandidate(ch.ID, valObj, cand)
				if err != nil {
					return nil, err
				}
				if !jsonValuesEqual(valObj["output"], res["text"]) {
					return nil, corruptSessionError()
				}
			}
		}
		if _, _, ok := records.ParseMessageKey(ch.ID); ok {
			if _, hasRef := valObj["responseRef"]; hasRef {
				res, err := messageResultFromCandidate(ch.ID, valObj, cand)
				if err != nil {
					return nil, err
				}
				if err := validateMessageBody(valObj, res); err != nil {
					return nil, err
				}
			}
		}
		if strings.HasPrefix(ch.ID, records.AttemptPrefix) {
			if _, hasRef := valObj["responseRef"]; hasRef {
				res, err := attemptResultFromCandidate(ch.ID, valObj, cand)
				if err != nil {
					return nil, err
				}
				for _, f := range []string{"text", "blocks", "stop"} {
					if !jsonValuesEqual(valObj[f], res[f]) {
						return nil, corruptSessionError()
					}
				}
			}
		}
	}

	// Pass 2: clone & physically deduplicate / externalize large response bodies.
	physical := make([]Change, len(changes))
	for i, ch := range changes {
		clonedVal := util.DeepCloneJSON(ch.Value)
		valObj, isObj := clonedVal.(map[string]any)
		if !isObj || valObj == nil {
			physical[i] = Change{ID: ch.ID, Value: clonedVal}
			continue
		}

		switch {
		case strings.HasPrefix(ch.ID, records.RequestPrefix) && valObj["result"] != nil:
			resObj := valObj["result"].(map[string]any)
			bodyBytes, err := util.CanonicalJSONBytes(map[string]any{"blocks": resObj["blocks"]})
			if err != nil {
				return nil, corruptSessionError()
			}
			encoded := map[string]any{"stop": resObj["stop"]}
			if len(bodyBytes) <= InlineBodyBytes {
				encoded["blocks"] = util.DeepCloneJSON(resObj["blocks"])
			} else {
				desc, err := writeResponseBody(journalPath, artifactsDir, bodyBytes)
				if err != nil {
					return nil, err
				}
				valObj["resultBody"] = desc
			}
			valObj["result"] = encoded
		case isTurnKey(ch.ID) && hasKey(valObj, "responseRef"):
			delete(valObj, "output")
		case strings.HasPrefix(ch.ID, records.AttemptPrefix) && hasKey(valObj, "responseRef"):
			delete(valObj, "text")
			delete(valObj, "blocks")
		case isMessageKey(ch.ID) && hasKey(valObj, "responseRef"):
			delete(valObj, "content")
			delete(valObj, "blocks")
		}

		// A request can own both a result and frozen messages in the same revision.
		if strings.HasPrefix(ch.ID, records.RequestPrefix) {
			if msgs, ok := valObj["messages"].([]any); ok {
				for _, m := range msgs {
					if mObj, ok := m.(map[string]any); ok && hasKey(mObj, "responseRef") {
						delete(mObj, "content")
						delete(mObj, "blocks")
					}
				}
			}
		}

		physical[i] = Change{ID: ch.ID, Value: valObj}
	}
	return physical, nil
}

func decodeResponseChanges(changes []Change, refRecords map[string]any, journalPath, artifactsDir string) ([]Change, error) {
	logical := make([]Change, len(changes))
	for i, ch := range changes {
		logical[i] = Change{ID: ch.ID, Value: util.DeepCloneJSON(ch.Value)}
	}

	// Pass 1: hydrate canonical request results.
	for i := range logical {
		ch := &logical[i]
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil {
			continue
		}
		if strings.HasPrefix(ch.ID, records.RequestPrefix) && (valObj["result"] != nil || hasKey(valObj, "resultBody")) {
			hydrated, err := decodeRequestResultShallow(ch.ID, valObj, journalPath, artifactsDir)
			if err != nil {
				return nil, err
			}
			delete(valObj, "resultBody")
			valObj["result"] = hydrated
		}
	}

	// Pass 2: resolve turns, messages, attempts against hydrated canonical requests.
	canonical := buildCandidateMap(logical, refRecords)
	type hydratedTurn struct {
		idx  int
		text any
	}
	type hydratedBody struct {
		idx    int
		text   any
		blocks any
	}
	var turns []hydratedTurn
	var msgs []hydratedBody
	var atts []hydratedBody

	for i, ch := range logical {
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil || !hasKey(valObj, "responseRef") {
			continue
		}
		switch {
		case isTurnKey(ch.ID):
			res, err := turnResultFromCandidate(ch.ID, valObj, canonical)
			if err != nil {
				return nil, err
			}
			if hasKey(valObj, "output") {
				return nil, corruptSessionError()
			}
			turns = append(turns, hydratedTurn{idx: i, text: res["text"]})
		case isMessageKey(ch.ID):
			res, err := messageResultFromCandidate(ch.ID, valObj, canonical)
			if err != nil {
				return nil, err
			}
			if hasKey(valObj, "content") || hasKey(valObj, "blocks") {
				return nil, corruptSessionError()
			}
			msgs = append(msgs, hydratedBody{idx: i, text: res["text"], blocks: util.DeepCloneJSON(res["blocks"])})
		case strings.HasPrefix(ch.ID, records.AttemptPrefix):
			res, err := attemptResultFromCandidate(ch.ID, valObj, canonical)
			if err != nil {
				return nil, err
			}
			if hasKey(valObj, "text") || hasKey(valObj, "blocks") || !jsonValuesEqual(valObj["stop"], res["stop"]) {
				return nil, corruptSessionError()
			}
			atts = append(atts, hydratedBody{idx: i, text: res["text"], blocks: util.DeepCloneJSON(res["blocks"])})
		}
	}
	for _, ht := range turns {
		logical[ht.idx].Value.(map[string]any)["output"] = ht.text
	}
	for _, ha := range atts {
		m := logical[ha.idx].Value.(map[string]any)
		m["text"] = ha.text
		m["blocks"] = ha.blocks
	}
	for _, hm := range msgs {
		m := logical[hm.idx].Value.(map[string]any)
		m["content"] = hm.text
		m["blocks"] = hm.blocks
	}

	// Pass 3: hydrate frozen request.messages history from hydrated originals.
	cand := buildCandidateMap(logical, refRecords)
	type hydratedPayload struct {
		idx     int
		ordinal int
		msg     map[string]any
	}
	var payloads []hydratedPayload
	for i, ch := range logical {
		if !strings.HasPrefix(ch.ID, records.RequestPrefix) {
			continue
		}
		valObj, ok := ch.Value.(map[string]any)
		if !ok || valObj == nil {
			continue
		}
		msgArr, ok := valObj["messages"].([]any)
		if !ok {
			continue
		}
		for ord, item := range msgArr {
			mObj, ok := item.(map[string]any)
			if !ok || !hasKey(mObj, "responseRef") {
				continue
			}
			if hasKey(mObj, "content") || hasKey(mObj, "blocks") {
				return nil, corruptSessionError()
			}
			orig, _, err := payloadOriginal(valObj, mObj, cand)
			if err != nil {
				return nil, err
			}
			payloads = append(payloads, hydratedPayload{
				idx:     i,
				ordinal: ord,
				msg:     util.DeepCloneJSON(orig).(map[string]any),
			})
		}
	}
	for _, hp := range payloads {
		logical[hp.idx].Value.(map[string]any)["messages"].([]any)[hp.ordinal] = hp.msg
	}
	return logical, nil
}

func isMessageKey(id string) bool {
	_, _, ok := records.ParseMessageKey(id)
	return ok
}

func isTurnKey(id string) bool {
	_, _, ok := records.ParseTurnKey(id)
	return ok
}

func hasKey(m map[string]any, key string) bool {
	_, exists := m[key]
	return exists
}

// jsonValuesEqual compares two JSON-shaped Go values semantically, treating equivalent numeric
// representations (e.g. int(1), uint64(1), float64(1), json.Number("1")) as equal.
func jsonValuesEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if sa, okA := a.(string); okA {
		sb, okB := b.(string)
		return okB && sa == sb
	}
	if ba, okA := a.(bool); okA {
		bb, okB := b.(bool)
		return okB && ba == bb
	}
	ca, errA := util.CanonicalJSONBytes(a)
	cb, errB := util.CanonicalJSONBytes(b)
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(ca, cb)
}
