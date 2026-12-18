package collaboration

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/tools"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// MaxPostToInboxDataBytes is the strict serialized UTF-8 byte ceiling (64 KiB) for PostToInboxOptions.Data.
const MaxPostToInboxDataBytes = 64 * 1024

// PostToInboxDelivery classifies the observable delivery effect of a durable inbox write.
type PostToInboxDelivery string

const (
	PostToInboxDeliveryWokeIdleTurn     PostToInboxDelivery = "woke_idle_turn"
	PostToInboxDeliveryQueuedActiveTurn PostToInboxDelivery = "queued_active_turn"
	PostToInboxDeliveryQueuedIdle       PostToInboxDelivery = "queued_idle"
	PostToInboxDeliveryQueuedPaused     PostToInboxDelivery = "queued_paused"
)

// PostToInboxOptions configures a durable host or peer inbox write (`conv:<cid>:inbox:<msgId>`).
type PostToInboxOptions struct {
	ToConversationID   string
	FromConversationID string
	Source             string
	SenderCallRef      string
	Content            string
	Data               map[string]any
	ArtifactRefs       []string
	ProducerCallRefs   map[string]string
	ArtifactOrigins    map[string]string
	CoalesceKey        string
	HasCoalesceKey     bool
	Wake               records.PostToInboxWakeMode
	RequestID          string
	HasRequestID       bool

	// RejectWithTargetClosed causes closed/closing targets to fail with `409 target-closed`
	// (strict `{conversationId, retention, canAsk: true, closedAt?}`) instead of `409 conversation-closed`.
	RejectWithTargetClosed bool

	// CheckCompatible enforces `core.EnsureCompatibleLocked(st)` before accepting the write
	// (strictly AFTER idempotency replay check so valid replays on drifted sessions still succeed).
	CheckCompatible bool

	// AttachWokenTurnLocked optionally attaches and reserves the woken conversation's driver
	// under `SessionCore.mu` right after an atomic idle-wake commit, returning an unlocked
	// launch closure. Falls back to `hostHooks.AttachWokenTurnLocked` when nil.
	AttachWokenTurnLocked func(st *host.SessionState, cid, turnID, requestID string) func()
}

// ValidatedPostToInboxInput holds the normalized, validated fields of a PostToInboxOptions request.
type ValidatedPostToInboxInput struct {
	ToConversationID   string
	FromConversationID string
	Source             string
	SenderCallRef      string
	Content            string
	Data               map[string]any
	ArtifactRefs       []string
	CoalesceKey        string
	Wake               records.PostToInboxWakeMode
	RequestID          string
}

// PostToInboxResult is the durable receipt returned by PostToInboxLocked / ExecutePostToInbox.
type PostToInboxResult struct {
	MessageID       string                      `json:"messageId"`
	ConversationID  string                      `json:"conversationId"`
	Status          string                      `json:"status"` // "woken" | "queued"
	Delivery        PostToInboxDelivery         `json:"delivery"`
	Woke            bool                        `json:"woke"`
	Coalesced       bool                        `json:"coalesced"`
	CoalesceCount   int                         `json:"coalesceCount"`
	CommitSeq       uint64                      `json:"commitSeq"`
	Replayed        bool                        `json:"replayed"`
	RequestID       string                      `json:"requestId,omitempty"`
	TurnID          string                      `json:"turnId,omitempty"`
	Wake            records.PostToInboxWakeMode `json:"wake,omitempty"`
	WakeAction      WakeMode                    `json:"-"`
	ShouldWakeIdle  bool                        `json:"-"`
	ShouldNotify    bool                        `json:"-"`
	TurnRequestID   string                      `json:"-"`
	LaunchWokenTurn func()                      `json:"-"`
}

// ArtifactTransferRecord describes the resolved origin provenance of one transferred artifact reference.
type ArtifactTransferRecord struct {
	ArtifactRef            string
	ProducerCallRef        string
	ProducerConversationID string
	Digest                 string
	FromMessageImage       bool
}

// InboxDeliveryItem is one normalized entry materialized inside a `conversation_inbox_delivery` event.
type InboxDeliveryItem struct {
	MessageID          string         `json:"messageId"`
	FromConversationID string         `json:"fromConversationId,omitempty"`
	Source             string         `json:"source,omitempty"`
	Content            string         `json:"content,omitempty"`
	Data               map[string]any `json:"data,omitempty"`
	ArtifactRefs       []string       `json:"artifactRefs,omitempty"`
	CoalesceKey        string         `json:"coalesceKey,omitempty"`
	CoalesceCount      int            `json:"coalesceCount,omitzero"`
	CreatedAt          string         `json:"createdAt"`
}

// DrainedInbox captures the single native `role: "event"` message change and matching compact
// `status: "delivered"` inbox tombstones produced by DrainInboxToEventChanges.
type DrainedInbox struct {
	EventMessageChange *storage.Change
	InboxChanges       []storage.Change
	DrainedIDs         []string
	NextMsgIndex       uint64
}

// EventReqKey returns the canonical idempotency receipt key `conv:<cid>:event-req:<requestId>`.
func EventReqKey(cid, requestID string) string {
	return records.ConvPrefix + cid + ":event-req:" + requestID
}

// ValidatePostToInboxInput validates and normalizes host/peer PostToInbox inputs.
func ValidatePostToInboxInput(opts PostToInboxOptions) (ValidatedPostToInboxInput, error) {
	if strings.TrimSpace(opts.ToConversationID) == "" {
		return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "conversationId",
		})
	}
	if opts.FromConversationID == "" && strings.TrimSpace(opts.Source) == "" {
		return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "source",
		})
	}

	if strings.TrimSpace(opts.Content) == "" {
		return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "content",
		})
	}
	var cleanData map[string]any
	if opts.Data != nil {
		raw, err := util.CanonicalJSONBytes(opts.Data)
		if err != nil {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "data",
			})
		}
		if len(raw) > MaxPostToInboxDataBytes {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field":    "data",
				"maxBytes": MaxPostToInboxDataBytes,
			})
		}
		decoded, err := util.DecodeStrictJSON(raw)
		if err != nil {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "data",
			})
		}
		obj, ok := decoded.(map[string]any)
		if !ok || obj == nil {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "data",
			})
		}
		cleanData = obj
	}

	var cleanCoalesceKey string
	if opts.HasCoalesceKey || opts.CoalesceKey != "" {
		trimmed := strings.TrimSpace(opts.CoalesceKey)
		if trimmed == "" {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "coalesceKey",
			})
		}
		cleanCoalesceKey = trimmed
	}
	var cleanRequestID string
	if opts.HasRequestID || opts.RequestID != "" {
		trimmed := strings.TrimSpace(opts.RequestID)
		if trimmed == "" {
			return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
				"field": "requestId",
			})
		}
		cleanRequestID = trimmed
	}

	wake := opts.Wake
	if wake == "" {
		wake = records.PostToInboxWakeAlways
	}
	if !wake.IsValid() {
		return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field": "wake",
			"wake":  string(wake),
		})
	}

	var refs []string
	if len(opts.ArtifactRefs) > 0 {
		seen := make(map[string]struct{}, len(opts.ArtifactRefs))
		refs = make([]string, 0, len(opts.ArtifactRefs))
		for _, rawRef := range opts.ArtifactRefs {
			ref := strings.TrimSpace(rawRef)
			if !tools.IsValidArtifactOrContinuationRef(ref) {
				return ValidatedPostToInboxInput{}, errors.NewService("invalid-input", 400, "", map[string]any{
					"field":       "artifactRefs",
					"artifactRef": rawRef,
				})
			}
			if _, dup := seen[ref]; dup {
				continue
			}
			seen[ref] = struct{}{}
			refs = append(refs, ref)
		}
	}

	return ValidatedPostToInboxInput{
		ToConversationID:   opts.ToConversationID,
		FromConversationID: opts.FromConversationID,
		Source:             strings.TrimSpace(opts.Source),
		SenderCallRef:      opts.SenderCallRef,
		Content:            opts.Content,
		Data:               cleanData,
		ArtifactRefs:       refs,
		CoalesceKey:        cleanCoalesceKey,
		Wake:               wake,
		RequestID:          cleanRequestID,
	}, nil
}

// LoadQueuedInbox returns all `status == "queued"` `conv:<cid>:inbox:*` records in workingSet
// sorted deterministically by `(createdAt ASC, messageId ASC)`.
func LoadQueuedInbox(ws map[string]any, cid string) []map[string]any {
	if len(ws) == 0 || cid == "" {
		return nil
	}
	var out []map[string]any
	for key, raw := range ws {
		inCID, msgID, ok := records.ParseInboxKey(key)
		if !ok || inCID != cid {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") != "queued" {
			continue
		}
		cloned := cloneMap(obj)
		if strField(cloned, "messageId") == "" {
			cloned["messageId"] = msgID
		}
		if strField(cloned, "toConversationId") == "" {
			cloned["toConversationId"] = cid
		}
		out = append(out, cloned)
	}
	slices.SortFunc(out, func(a, b map[string]any) int {
		if c := cmp.Compare(strField(a, "createdAt"), strField(b, "createdAt")); c != 0 {
			return c
		}
		return cmp.Compare(strField(a, "messageId"), strField(b, "messageId"))
	})
	return out
}

// HasWakeableInbox reports whether cid has any queued inbox message with `wake != "never"` (zero pread).
func HasWakeableInbox(ws map[string]any, cid string) bool {
	if len(ws) == 0 || cid == "" {
		return false
	}
	for key, raw := range ws {
		inCID, _, ok := records.ParseInboxKey(key)
		if !ok || inCID != cid {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil || strField(obj, "status") != "queued" {
			continue
		}
		if strField(obj, "wake") != string(records.PostToInboxWakeNever) {
			return true
		}
	}
	return false
}

// HasAlwaysWakeInbox reports whether cid has any queued inbox message with `wake == "always"`
// or omitted wake default (zero pread).
func HasAlwaysWakeInbox(ws map[string]any, cid string) bool {
	if len(ws) == 0 || cid == "" {
		return false
	}
	for key, raw := range ws {
		inCID, _, ok := records.ParseInboxKey(key)
		if !ok || inCID != cid {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil || strField(obj, "status") != "queued" {
			continue
		}
		wake := strField(obj, "wake")
		if wake == "" || wake == string(records.PostToInboxWakeAlways) {
			return true
		}
	}
	return false
}

// CountQueuedAlwaysWakeInbox counts queued `wake == "always"` (or default) inbox records across
// all conversations in workingSet (zero pread).
func CountQueuedAlwaysWakeInbox(ws map[string]any) int {
	count := 0
	for key, raw := range ws {
		if _, _, ok := records.ParseInboxKey(key); !ok {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil || strField(obj, "status") != "queued" {
			continue
		}
		wake := strField(obj, "wake")
		if wake == "" || wake == string(records.PostToInboxWakeAlways) {
			count++
		}
	}
	return count
}

// HasPendingAskUser reports whether cid currently owns a pending `ask_user` interaction in workingSet
// (zero pread). Used to protect pending HITL prompts from unintended inbox/delegation auto-wake.
func HasPendingAskUser(ws map[string]any, cid string) bool {
	if len(ws) == 0 || cid == "" {
		return false
	}
	for key, raw := range ws {
		if !strings.HasPrefix(key, records.InteractionPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		if strField(obj, "status") == string(records.InteractionStatusPending) &&
			strField(obj, "kind") == string(records.InteractionKindAskUser) &&
			strField(obj, "conversationId") == cid {
			return true
		}
	}
	return false
}

// HasTransferredArtifacts performs a zero-pread check for whether cid has received any transferred
// `artifactRefs` spanning `conv:<cid>:inbox:*` (delivered) ∪ `delegation:*` (non-queued targeting cid).
func HasTransferredArtifacts(ws map[string]any, cid string) bool {
	if len(ws) == 0 || cid == "" {
		return false
	}
	inboxPrefix := records.ConvPrefix + cid + ":inbox:"
	for key, raw := range ws {
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		isDeliveredInbox := strings.HasPrefix(key, inboxPrefix) && strField(obj, "status") == "delivered"
		isAssignedDelegation := strings.HasPrefix(key, records.DelegationPrefix) &&
			strField(obj, "targetConversationId") == cid &&
			strField(obj, "status") != string(records.DelegationStatusQueued)
		if !isDeliveredInbox && !isAssignedDelegation {
			continue
		}
		if len(extractStringSlice(obj["artifactRefs"])) > 0 {
			return true
		}
	}
	return false
}

// ResolveSessionArtifactProducer validates artifactRef syntax and resolves its origin producer
// across `call:*`, delivered `inbox:*` (`artifactOrigins` / `producerCallRefs` / `producerCallRef` /
// `sourceCallRef`), and non-queued `delegation:*` records using zero journal preads.
//
// When senderCID is non-empty, enforces that senderCID owns or legitimately received artifactRef
// (preserving multi-hop origin provenance across `A -> B -> C` transfers); otherwise verifies
// session-wide reachability on the active branch.
func ResolveSessionArtifactProducer(
	j *storage.Journal,
	artifactRef string,
	senderCID string,
) (ArtifactTransferRecord, error) {
	ref := strings.TrimSpace(artifactRef)
	if !tools.IsValidArtifactOrContinuationRef(ref) {
		return ArtifactTransferRecord{}, errors.NewService("invalid-input", 400, "", map[string]any{
			"field":       "artifactRefs",
			"artifactRef": artifactRef,
		})
	}
	if j == nil {
		return ArtifactTransferRecord{}, errors.NewService("artifact-not-found", 404, "", map[string]any{
			"artifactRef": ref,
		})
	}

	ws := j.WorkingSet()
	matches := j.FindMatchingArtifactProducers(ref)
	isP1 := strings.HasPrefix(ref, "p1.")

	if senderCID == "" {
		if len(matches) > 0 {
			m := matches[0]
			return ArtifactTransferRecord{
				ArtifactRef:            ref,
				ProducerCallRef:        m.Meta.CallRef,
				ProducerConversationID: m.Meta.ConversationID,
				Digest:                 m.Digest,
			}, nil
		}
		if !isP1 && j.HasCommittedMessageImageRef(ref) {
			return ArtifactTransferRecord{
				ArtifactRef:      ref,
				Digest:           ref,
				FromMessageImage: true,
			}, nil
		}
		return ArtifactTransferRecord{}, errors.NewService("artifact-not-found", 404, "", map[string]any{
			"artifactRef": ref,
		})
	}

	// 1. Direct own producer call owned by senderCID.
	for _, m := range matches {
		if m.Meta.ConversationID == senderCID {
			return ArtifactTransferRecord{
				ArtifactRef:            ref,
				ProducerCallRef:        m.Meta.CallRef,
				ProducerConversationID: m.Meta.ConversationID,
				Digest:                 m.Digest,
			}, nil
		}
	}

	// 2. Multi-hop transferred artifact received via delivered inbox:* or non-queued delegation:*.
	originCallRef, hasTransfer := findSenderArtifactTransferOrigin(ws, senderCID, ref)
	if hasTransfer {
		if len(matches) > 0 {
			chosen := matches[0]
			if originCallRef != "" {
				for _, m := range matches {
					if m.Meta.CallRef == originCallRef {
						chosen = m
						break
					}
				}
			}
			resolvedCallRef := cmp.Or(originCallRef, chosen.Meta.CallRef)
			return ArtifactTransferRecord{
				ArtifactRef:            ref,
				ProducerCallRef:        resolvedCallRef,
				ProducerConversationID: chosen.Meta.ConversationID,
				Digest:                 chosen.Digest,
			}, nil
		}
		if !isP1 && j.HasCommittedMessageImageRef(ref) {
			return ArtifactTransferRecord{
				ArtifactRef:      ref,
				ProducerCallRef:  originCallRef,
				Digest:           ref,
				FromMessageImage: true,
			}, nil
		}
	}

	// 3. Fallback unified accessibility check (covers digest vs p1 alias matches via workingSet).
	if prodCallRef, digest, ok := tools.FindAccessibleArtifactProducer(j, senderCID, ref); ok {
		var prodCID string
		for _, m := range matches {
			if m.Meta.CallRef == prodCallRef {
				prodCID = m.Meta.ConversationID
				break
			}
		}
		return ArtifactTransferRecord{
			ArtifactRef:            ref,
			ProducerCallRef:        prodCallRef,
			ProducerConversationID: prodCID,
			Digest:                 digest,
		}, nil
	}

	return ArtifactTransferRecord{}, errors.NewService("artifact-not-found", 404, "", map[string]any{
		"artifactRef": ref,
	})
}

// AssertSessionArtifactRefsReachable verifies that every ref in artifactRefs is syntactically valid
// and reachable on j's active branch, returning a map of `artifactRef -> originProducerCallRef`.
func AssertSessionArtifactRefsReachable(j *storage.Journal, artifactRefs []string) (map[string]string, error) {
	if len(artifactRefs) == 0 {
		return nil, nil
	}
	origins := make(map[string]string, len(artifactRefs))
	for _, ref := range artifactRefs {
		rec, err := ResolveSessionArtifactProducer(j, ref, "")
		if err != nil {
			return nil, err
		}
		if rec.ProducerCallRef != "" {
			origins[rec.ArtifactRef] = rec.ProducerCallRef
		}
	}
	if len(origins) == 0 {
		return nil, nil
	}
	return origins, nil
}

func findSenderArtifactTransferOrigin(ws map[string]any, senderCID, artifactRef string) (originCallRef string, found bool) {
	if len(ws) == 0 || senderCID == "" || artifactRef == "" {
		return "", false
	}
	inboxPrefix := records.ConvPrefix + senderCID + ":inbox:"

	// Sort keys for deterministic multi-hop origin resolution.
	keys := slices.Sorted(maps.Keys(ws))
	for _, key := range keys {
		obj, ok := ws[key].(map[string]any)
		if !ok || obj == nil {
			continue
		}
		isDeliveredInbox := strings.HasPrefix(key, inboxPrefix) && strField(obj, "status") == "delivered"
		isAssignedDelegation := strings.HasPrefix(key, records.DelegationPrefix) &&
			strField(obj, "targetConversationId") == senderCID &&
			strField(obj, "status") != string(records.DelegationStatusQueued)
		if !isDeliveredInbox && !isAssignedDelegation {
			continue
		}
		refs := extractStringSlice(obj["artifactRefs"])
		if !slices.Contains(refs, artifactRef) {
			continue
		}
		if origins := extractStringMap(obj["artifactOrigins"]); origins[artifactRef] != "" {
			return origins[artifactRef], true
		}
		if prods := extractStringMap(obj["producerCallRefs"]); prods[artifactRef] != "" {
			return prods[artifactRef], true
		}
		if p := cmp.Or(strField(obj, "producerCallRef"), strField(obj, "sourceCallRef")); p != "" {
			return p, true
		}
		return "", true
	}
	return "", false
}

func mergeWakeMode(a, b records.PostToInboxWakeMode) records.PostToInboxWakeMode {
	rank := func(w records.PostToInboxWakeMode) int {
		switch w {
		case records.PostToInboxWakeNever:
			return 0
		case records.PostToInboxWakeIfActive:
			return 1
		default:
			return 2
		}
	}
	if rank(a) >= rank(b) {
		if a == "" {
			return records.PostToInboxWakeAlways
		}
		return a
	}
	if b == "" {
		return records.PostToInboxWakeAlways
	}
	return b
}

// BuildOrCoalesceExternalInboxRecord constructs a new queued inbox record or coalesces in-place
// into an existing queued record sharing `coalesceKey`, preserving multi-hop `artifactOrigins` and
// `producerCallRefs` and monotonically elevating `wake` (`always > if_active > never`).
func BuildOrCoalesceExternalInboxRecord(
	ws map[string]any,
	input ValidatedPostToInboxInput,
	producerCallRefs map[string]string,
	artifactOrigins map[string]string,
	stamp string,
) (record map[string]any, messageID string, coalesced bool) {
	effectiveOrigins := make(map[string]string)
	for k, v := range producerCallRefs {
		if v != "" {
			effectiveOrigins[k] = v
		}
	}
	for k, v := range artifactOrigins {
		if v != "" {
			effectiveOrigins[k] = v
		}
	}

	if input.CoalesceKey != "" {
		queued := LoadQueuedInbox(ws, input.ToConversationID)
		for _, existing := range queued {
			if strField(existing, "coalesceKey") != input.CoalesceKey {
				continue
			}
			msgID := strField(existing, "messageId")
			merged := cloneMap(existing)
			merged["updatedAt"] = stamp

			prevCount := 1
			if n, ok := util.ParseSafeNonNegInt(existing["coalesceCount"]); ok && n >= 1 {
				prevCount = int(n)
			}
			merged["coalesceCount"] = prevCount + 1

			if input.Source != "" {
				merged["source"] = input.Source
			}
			if input.FromConversationID != "" {
				merged["fromConversationId"] = input.FromConversationID
			}
			if input.SenderCallRef != "" {
				merged["senderCallRef"] = input.SenderCallRef
			}
			if input.Content != "" {
				merged["content"] = input.Content
			} else {
				delete(merged, "content")
			}
			if input.Data != nil {
				merged["data"] = util.DeepCloneJSON(input.Data)
			} else {
				delete(merged, "data")
			}
			if input.RequestID != "" {
				merged["requestId"] = input.RequestID
			}

			prevWake := records.PostToInboxWakeMode(strField(existing, "wake"))
			merged["wake"] = string(mergeWakeMode(prevWake, input.Wake))

			mergedRefs := extractStringSlice(existing["artifactRefs"])
			for _, ref := range input.ArtifactRefs {
				if !slices.Contains(mergedRefs, ref) {
					mergedRefs = append(mergedRefs, ref)
				}
			}
			if len(mergedRefs) > 0 {
				merged["artifactRefs"] = mergedRefs
			}

			mergedProducers := extractStringMap(existing["producerCallRefs"])
			if mergedProducers == nil {
				mergedProducers = make(map[string]string)
			}
			for k, v := range effectiveOrigins {
				if v != "" {
					mergedProducers[k] = v
				}
			}
			mergedOrigins := extractStringMap(existing["artifactOrigins"])
			if mergedOrigins == nil {
				mergedOrigins = make(map[string]string)
			}
			for k, v := range effectiveOrigins {
				if v != "" {
					mergedOrigins[k] = v
				}
			}
			if len(mergedProducers) > 0 {
				merged["producerCallRefs"] = mergedProducers
				if strField(merged, "producerCallRef") == "" {
					for _, ref := range mergedRefs {
						if p := mergedProducers[ref]; p != "" {
							merged["producerCallRef"] = p
							break
						}
					}
				}
			}
			if len(mergedOrigins) > 0 {
				merged["artifactOrigins"] = mergedOrigins
			}

			return merged, msgID, true
		}
	}

	msgID := "msg_" + util.NewUUID()[:12]
	rec := map[string]any{
		"messageId":        msgID,
		"toConversationId": input.ToConversationID,
		"wake":             string(input.Wake),
		"status":           "queued",
		"createdAt":        stamp,
		"updatedAt":        stamp,
	}
	if input.FromConversationID != "" {
		rec["fromConversationId"] = input.FromConversationID
	}
	if input.Source != "" {
		rec["source"] = input.Source
	}
	if input.SenderCallRef != "" {
		rec["senderCallRef"] = input.SenderCallRef
	}
	if input.Content != "" {
		rec["content"] = input.Content
	}
	if input.Data != nil {
		rec["data"] = util.DeepCloneJSON(input.Data)
	}
	if len(input.ArtifactRefs) > 0 {
		rec["artifactRefs"] = slices.Clone(input.ArtifactRefs)
	}
	if len(effectiveOrigins) > 0 {
		rec["producerCallRefs"] = maps.Clone(effectiveOrigins)
		rec["artifactOrigins"] = maps.Clone(effectiveOrigins)
		for _, ref := range input.ArtifactRefs {
			if p := effectiveOrigins[ref]; p != "" {
				rec["producerCallRef"] = p
				break
			}
		}
	}
	rec["coalesceCount"] = 1
	if input.CoalesceKey != "" {
		rec["coalesceKey"] = input.CoalesceKey
	}
	if input.RequestID != "" {
		rec["requestId"] = input.RequestID
	}
	return rec, msgID, false
}

func computePostToInboxFingerprint(input ValidatedPostToInboxInput) (string, error) {
	payload := map[string]any{
		"toConversationId": input.ToConversationID,
		"source":           input.Source,
		"wake":             string(input.Wake),
	}
	if input.FromConversationID != "" {
		payload["fromConversationId"] = input.FromConversationID
	}
	if input.Content != "" {
		payload["content"] = input.Content
	}
	if input.Data != nil {
		payload["data"] = input.Data
	}
	if len(input.ArtifactRefs) > 0 {
		payload["artifactRefs"] = input.ArtifactRefs
	}
	if input.CoalesceKey != "" {
		payload["coalesceKey"] = input.CoalesceKey
	}
	canon, err := util.CanonicalJSONBytes(payload)
	if err != nil {
		return "", errors.NewService("invalid-input", 400, "", nil)
	}
	return util.SHA256Hex(canon), nil
}

// PostToInboxLocked validates, checks idempotency (`conv:<cid>:event-req:<requestId>`) BEFORE
// compatibility gating, rejects closed/closing targets, verifies artifactRefs, coalesces or
// inserts `conv:<cid>:inbox:<msgId>`, and commits atomically under `SessionCore.mu`.
//
// When waking an `idle` non-protected target (`wake: "always"` on compatible session with no
// running driver and no pending `ask_user`), absorbs any leading binding-only FIFO
// `pending-directive`s, creates the running `turn:*` (with `branchId` and `startedAt`),
// transitions `conversation` -> `active`, and commits `inbox:*` + `event-req:*` in the exact
// same atomic `CommitWithTimelineLocked` batch.
//
// Callers MUST invoke any resulting wake/notify action (`res.LaunchWokenTurn` /
// `res.ShouldWakeIdle` / `res.ShouldNotify`) strictly OUTSIDE `SessionCore.mu`.
func PostToInboxLocked(
	core *host.SessionCore,
	st *host.SessionState,
	hostHooks *CollaborationHost,
	opts PostToInboxOptions,
) (PostToInboxResult, error) {
	if core == nil || st == nil || st.Journal == nil {
		return PostToInboxResult{}, errors.NewService("session-closed", 503, "", nil)
	}

	input, err := ValidatePostToInboxInput(opts)
	if err != nil {
		return PostToInboxResult{}, err
	}

	cid := input.ToConversationID

	// Check idempotency replay STRICTLY BEFORE EnsureCompatibleLocked so valid replays on
	// drifted/incompatible sessions still return their cached durable receipt.
	var fingerprint string
	if input.RequestID != "" {
		fingerprint, err = computePostToInboxFingerprint(input)
		if err != nil {
			return PostToInboxResult{}, err
		}
		existingRaw, err := st.Journal.GetRecord(EventReqKey(cid, input.RequestID))
		if err != nil {
			return PostToInboxResult{}, err
		}
		if existing, ok := existingRaw.(map[string]any); ok && existing != nil {
			if strField(existing, "fingerprint") != fingerprint {
				return PostToInboxResult{}, errors.NewService("request-id-conflict", 409, "", map[string]any{
					"conversationId": cid,
					"requestId":      input.RequestID,
				})
			}
			cc := 1
			if n, ok := util.ParseSafeNonNegInt(existing["coalesceCount"]); ok && n >= 1 {
				cc = int(n)
			}
			coalesced, _ := existing["coalesced"].(bool)
			wokeVal, hasWoke := existing["woke"].(bool)
			delivery := normalizeReplayInboxDelivery(strField(existing, "delivery"), wokeVal, hasWoke)
			if !hasWoke {
				wokeVal = delivery == PostToInboxDeliveryWokeIdleTurn
			}
			status := strField(existing, "status")
			if status == "" {
				if wokeVal {
					status = "woken"
				} else {
					status = "queued"
				}
			}
			commitSeq, _ := util.ParseSafeNonNegInt(existing["commitSeq"])
			return PostToInboxResult{
				MessageID:      strField(existing, "messageId"),
				ConversationID: cid,
				Status:         status,
				Delivery:       delivery,
				Woke:           wokeVal,
				Coalesced:      coalesced,
				CoalesceCount:  cc,
				CommitSeq:      commitSeq,
				Replayed:       true,
				RequestID:      cmp.Or(strField(existing, "requestId"), input.RequestID),
				TurnID:         strField(existing, "turnId"),
				Wake:           records.PostToInboxWakeMode(cmp.Or(strField(existing, "wake"), string(input.Wake))),
			}, nil
		}
	}

	conv := st.GetConversation(cid)
	if conv == nil {
		return PostToInboxResult{}, errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": cid,
		})
	}

	if opts.RejectWithTargetClosed {
		if err := core.IsTargetBlockedLocked(st, cid); err != nil {
			return PostToInboxResult{}, err
		}
	} else {
		if err := core.IsConversationBlockedLocked(st, cid); err != nil {
			return PostToInboxResult{}, err
		}
	}

	if opts.CheckCompatible {
		if err := core.EnsureCompatibleLocked(st); err != nil {
			return PostToInboxResult{}, err
		}
	}

	resolvedProducers := cloneStringMap(opts.ProducerCallRefs)
	resolvedOrigins := cloneStringMap(opts.ArtifactOrigins)
	if len(input.ArtifactRefs) > 0 {
		if resolvedProducers == nil {
			resolvedProducers = make(map[string]string, len(input.ArtifactRefs))
		}
		if resolvedOrigins == nil {
			resolvedOrigins = make(map[string]string, len(input.ArtifactRefs))
		}
		for _, ref := range input.ArtifactRefs {
			rec, err := ResolveSessionArtifactProducer(st.Journal, ref, input.FromConversationID)
			if err != nil {
				return PostToInboxResult{}, err
			}
			if rec.ProducerCallRef != "" {
				if resolvedProducers[ref] == "" {
					resolvedProducers[ref] = rec.ProducerCallRef
				}
				if resolvedOrigins[ref] == "" {
					resolvedOrigins[ref] = rec.ProducerCallRef
				}
			}
		}
	}

	stamp := util.NowISO()
	ws := st.Journal.WorkingSet()
	inboxRec, msgID, coalesced := BuildOrCoalesceExternalInboxRecord(ws, input, resolvedProducers, resolvedOrigins, stamp)
	effectiveWake := records.PostToInboxWakeMode(strField(inboxRec, "wake"))
	if effectiveWake == "" {
		effectiveWake = input.Wake
	}

	lifecycle := records.ConversationLifecycle(strField(conv, "lifecycle"))
	driverRunning := hostHooks.isDriverRunningLocked(st, cid)
	hasAskUser := HasPendingAskUser(ws, cid)
	isProtectedHumanWait := lifecycle == records.LifecyclePaused || hasAskUser
	canWakeIdle := lifecycle == records.LifecycleIdle &&
		!driverRunning &&
		!isProtectedHumanWait &&
		effectiveWake == records.PostToInboxWakeAlways &&
		st.Compatible

	var (
		delivery       PostToInboxDelivery
		woke           bool
		status         string
		wakeAction     WakeMode
		shouldWakeIdle bool
		shouldNotify   bool
	)

	switch {
	case canWakeIdle:
		delivery = PostToInboxDeliveryWokeIdleTurn
		woke = true
		status = "woken"
		shouldWakeIdle = true
		wakeAction = WakeModeAutoWake
	case lifecycle == records.LifecyclePaused:
		delivery = PostToInboxDeliveryQueuedPaused
		woke = false
		status = "queued"
	case lifecycle == records.LifecycleIdle && !driverRunning:
		delivery = PostToInboxDeliveryQueuedIdle
		woke = false
		status = "queued"
	default:
		delivery = PostToInboxDeliveryQueuedActiveTurn
		woke = !isProtectedHumanWait && effectiveWake != records.PostToInboxWakeNever
		if woke {
			status = "woken"
			shouldNotify = true
			wakeAction = WakeModeNotify
		} else {
			status = "queued"
		}
	}

	cc := 1
	if n, ok := util.ParseSafeNonNegInt(inboxRec["coalesceCount"]); ok && n >= 1 {
		cc = int(n)
	}

	changes := make([]storage.Change, 0, 6)
	changes = append(changes, storage.Change{
		ID:    records.InboxKey(cid, msgID),
		Value: inboxRec,
	})

	var (
		turnID                 string
		turnReqID              string
		absorbedIDs            map[string]struct{}
		hasMaxSessionTokensUpd bool
		maxSessionTokensVal    any
		fbMap                  map[string]string
	)

	if canWakeIdle {
		updatedConv := cloneMap(conv)
		baseBinding, _ := updatedConv["activeBinding"].(map[string]any)
		projected := cloneMap(baseBinding)
		var lastFallback *surface.BindingFallbackReason

		var liveProfile *definitions.ProfileDefinition
		if st.Surface != nil {
			if pk := strField(updatedConv, "profileKey"); pk != "" {
				liveProfile = st.Surface.ProfileMap[pk]
			}
		}
		if st.Surface != nil && liveProfile != nil {
			initRes, fbErr := surface.ResolveBindingWithFallback(
				st.Surface, st.BindingFallback, surface.PhaseExecution, st.SessionID, cid, liveProfile, projected,
			)
			if fbErr != nil {
				return PostToInboxResult{}, fbErr
			}
			if initRes.UpdatedActiveBinding != nil {
				projected = initRes.UpdatedActiveBinding
			}
			if initRes.FallbackReason != nil {
				lastFallback = initRes.FallbackReason
			}
		}

		// Absorb any leading binding-only FIFO `pending-directive`s in strict persisted order,
		// stopping at the first directive carrying a user message or formal delegation.
		durableQueued := LoadQueuedPendingDirectives(ws, cid)
		var nextMeta map[string]any
		for _, pd := range durableQueued {
			if pendingDirectiveHasMessageOrDelegation(pd) {
				break
			}
			if st.Surface != nil && liveProfile != nil {
				var fb *surface.BindingFallbackReason
				projected, fb, err = replaySingleQueuedDirectiveBinding(
					st, st.Surface, liveProfile, cid, projected, pd,
				)
				if err != nil {
					return PostToInboxResult{}, err
				}
				if fb != nil {
					lastFallback = fb
				}
			} else if pdBehaviors := extractDirectiveBehaviors(pd); len(pdBehaviors) > 0 {
				projected = ApplyBindingBehaviors(projected, pdBehaviors, liveProfile, nil)
			}
			if rawMax, hasMax := extractMaxSessionTokensFromPendingDirective(pd); hasMax {
				if nextMeta == nil {
					if m, ok := ws[records.SessionMetaKey].(map[string]any); ok && m != nil {
						nextMeta = cloneMap(m)
					} else {
						nextMeta = map[string]any{}
					}
				}
				applySessionMetaMaxSessionTokens(nextMeta, rawMax, stamp)
				hasMaxSessionTokensUpd = true
				maxSessionTokensVal = rawMax
			}
			pdReqID := strField(pd, "requestId")
			settledPD := cloneMap(pd)
			settledPD["status"] = string(records.PendingDirectiveIncluded)
			settledPD["settledAt"] = stamp
			changes = append(changes, storage.Change{
				ID:    records.PendingDirectiveKey(cid, pdReqID),
				Value: settledPD,
			})
			if absorbedIDs == nil {
				absorbedIDs = make(map[string]struct{})
			}
			absorbedIDs[pdReqID] = struct{}{}
		}
		if nextMeta != nil {
			changes = append(changes, storage.Change{
				ID:    records.SessionMetaKey,
				Value: nextMeta,
			})
		}

		branchID := strField(updatedConv, "activeBranchId")
		if branchID == "" {
			if cur, ok := ws[records.CurrentKey].(map[string]any); ok && cur != nil {
				branchID = strField(cur, "branchId")
			}
		}
		if branchID == "" {
			branchID = "main"
		}

		turnID = util.NewUUID()
		turnReqID = cmp.Or(input.RequestID, "inbox_"+util.NewUUID()[:12])

		if projected != nil {
			updatedConv["activeBinding"] = projected
		}
		updatedConv["lifecycle"] = string(records.LifecycleActive)
		updatedConv["activeTurnId"] = turnID
		delete(updatedConv, "pauseReason")
		delete(updatedConv, "pauseNote")
		updatedConv["updatedAt"] = stamp

		turnRec := map[string]any{
			"turnId":         turnID,
			"conversationId": cid,
			"requestId":      turnReqID,
			"branchId":       branchID,
			"status":         "running",
			"startedAt":      stamp,
			"createdAt":      stamp,
		}
		changes = append(changes,
			storage.Change{ID: records.TurnKey(cid, turnID), Value: turnRec},
			storage.Change{ID: records.ConversationKey(cid), Value: updatedConv},
		)
		if lastFallback != nil {
			fbMap = map[string]string{cid: string(*lastFallback)}
		}
	}

	predictedSeq := st.Journal.Seq() + 1
	if input.RequestID != "" {
		receipt := map[string]any{
			"requestId":      input.RequestID,
			"conversationId": cid,
			"messageId":      msgID,
			"fingerprint":    fingerprint,
			"status":         status,
			"delivery":       string(delivery),
			"woke":           woke,
			"coalesced":      coalesced,
			"coalesceCount":  cc,
			"commitSeq":      predictedSeq,
			"wake":           string(effectiveWake),
			"createdAt":      stamp,
		}
		if turnID != "" {
			receipt["turnId"] = turnID
		}
		changes = append(changes, storage.Change{
			ID:    EventReqKey(cid, input.RequestID),
			Value: receipt,
		})
	}

	batch, err := core.CommitWithTimelineLocked(st, changes, host.CommitOptions{
		FallbackReasons: fbMap,
	})
	if err != nil {
		return PostToInboxResult{}, err
	}

	if hasMaxSessionTokensUpd {
		syncStateLimitOverrideMaxSessionTokens(st, maxSessionTokensVal)
	}
	if len(absorbedIDs) > 0 && hostHooks != nil && hostHooks.PruneAbsorbedDirectivesLocked != nil {
		hostHooks.PruneAbsorbedDirectivesLocked(cid, absorbedIDs)
	}

	var launchFn func()
	if canWakeIdle && turnID != "" {
		if opts.AttachWokenTurnLocked != nil {
			launchFn = opts.AttachWokenTurnLocked(st, cid, turnID, turnReqID)
		} else if hostHooks != nil && hostHooks.AttachWokenTurnLocked != nil {
			launchFn = hostHooks.AttachWokenTurnLocked(st, cid, turnID, turnReqID)
		}
	}

	commitSeq := predictedSeq
	if batch != nil {
		commitSeq = batch.Seq
	}

	return PostToInboxResult{
		MessageID:       msgID,
		ConversationID:  cid,
		Status:          status,
		Delivery:        delivery,
		Woke:            woke,
		Coalesced:       coalesced,
		CoalesceCount:   cc,
		CommitSeq:       commitSeq,
		Replayed:        false,
		RequestID:       input.RequestID,
		TurnID:          turnID,
		Wake:            effectiveWake,
		WakeAction:      wakeAction,
		ShouldWakeIdle:  shouldWakeIdle,
		ShouldNotify:    shouldNotify,
		TurnRequestID:   turnReqID,
		LaunchWokenTurn: launchFn,
	}, nil
}

func normalizeReplayInboxDelivery(raw string, woke bool, hasWoke bool) PostToInboxDelivery {
	switch PostToInboxDelivery(raw) {
	case PostToInboxDeliveryWokeIdleTurn,
		PostToInboxDeliveryQueuedActiveTurn,
		PostToInboxDeliveryQueuedIdle,
		PostToInboxDeliveryQueuedPaused:
		return PostToInboxDelivery(raw)
	case "woke_turn":
		return PostToInboxDeliveryWokeIdleTurn
	default:
		if hasWoke && woke {
			return PostToInboxDeliveryWokeIdleTurn
		}
		return PostToInboxDeliveryQueuedIdle
	}
}

// ExecutePostToInbox commits a durable inbox entry via PostToInboxLocked under SessionCore.mu
// and dispatches peer wake/boundary notification strictly outside SessionCore.mu.
func ExecutePostToInbox(
	ctx context.Context,
	core *host.SessionCore,
	hostHooks *CollaborationHost,
	opts PostToInboxOptions,
) (PostToInboxResult, error) {
	if core == nil {
		return PostToInboxResult{}, errors.NewService("session-closed", 503, "", nil)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var res PostToInboxResult
	err := core.WithState(ctx, func(st *host.SessionState) error {
		r, err := PostToInboxLocked(core, st, hostHooks, opts)
		if err != nil {
			return err
		}
		res = r
		return nil
	})
	if err != nil {
		return PostToInboxResult{}, err
	}

	if !res.Replayed {
		dispatchPostToInboxWakeUnlocked(hostHooks, res)
	}
	return res, nil
}

func dispatchPostToInboxWakeUnlocked(hostHooks *CollaborationHost, res PostToInboxResult) {
	if res.LaunchWokenTurn != nil {
		res.LaunchWokenTurn()
		return
	}
	if hostHooks == nil {
		return
	}
	if res.ShouldWakeIdle {
		if res.TurnID != "" && hostHooks.StartTurn != nil {
			hostHooks.StartTurn(res.ConversationID, res.TurnID, res.TurnRequestID)
			return
		}
		if hostHooks.WakePeer != nil {
			hostHooks.WakePeer(res.ConversationID, WakeModeAutoWake)
		} else if hostHooks.ScheduleDrain != nil {
			hostHooks.ScheduleDrain(res.ConversationID)
		}
		return
	}
	if res.ShouldNotify {
		if hostHooks.WakePeer != nil {
			hostHooks.WakePeer(res.ConversationID, WakeModeNotify)
		} else if hostHooks.NotifyBoundary != nil {
			hostHooks.NotifyBoundary(res.ConversationID)
		}
	}
}

// DrainInboxToEventChanges drains all currently queued `conv:<cid>:inbox:*` items for cid into:
//   - ONE native `role: "event"` (`event: "conversation_inbox_delivery"`) message record (NEVER fake `role: "user"`),
//   - Compact `status: "delivered"` tombstones for each drained inbox record that strip large `content`/`data`
//     while preserving `artifactRefs`, `producerCallRef`, `producerCallRefs`, and `artifactOrigins` so
//     workingSet retention keeps zero-pread `read_artifact` and multi-hop provenance intact.
func DrainInboxToEventChanges(
	ws map[string]any,
	cid string,
	nextMsgIndex uint64,
	turnID string,
	requestID string,
	stamp string,
) DrainedInbox {
	queued := LoadQueuedInbox(ws, cid)
	if len(queued) == 0 {
		return DrainedInbox{NextMsgIndex: nextMsgIndex}
	}
	if stamp == "" {
		stamp = util.NowISO()
	}

	items := make([]InboxDeliveryItem, 0, len(queued))
	drainedIDs := make([]string, 0, len(queued))
	sources := make([]string, 0, len(queued))
	var allArtifacts []string
	inboxChanges := make([]storage.Change, 0, len(queued))

	for _, rec := range queued {
		msgID := strField(rec, "messageId")
		drainedIDs = append(drainedIDs, msgID)

		fromCID := strField(rec, "fromConversationId")
		src := strField(rec, "source")
		if src != "" && !slices.Contains(sources, src) {
			sources = append(sources, src)
		} else if src == "" && fromCID != "" && !slices.Contains(sources, fromCID) {
			sources = append(sources, fromCID)
		}

		refs := extractStringSlice(rec["artifactRefs"])
		for _, r := range refs {
			if !slices.Contains(allArtifacts, r) {
				allArtifacts = append(allArtifacts, r)
			}
		}

		var dataMap map[string]any
		if rawData, ok := rec["data"].(map[string]any); ok && rawData != nil {
			dataMap = cloneMap(rawData)
		}

		cc := 0
		if n, ok := util.ParseSafeNonNegInt(rec["coalesceCount"]); ok && n > 0 {
			cc = int(n)
		}

		items = append(items, InboxDeliveryItem{
			MessageID:          msgID,
			FromConversationID: fromCID,
			Source:             src,
			Content:            strField(rec, "content"),
			Data:               dataMap,
			ArtifactRefs:       refs,
			CoalesceKey:        strField(rec, "coalesceKey"),
			CoalesceCount:      cc,
			CreatedAt:          strField(rec, "createdAt"),
		})

		// Compact delivered tombstone: strips large `content` & `data`, preserves artifact provenance
		// when `artifactRefs` is non-empty so `ShouldKeepInWorkingSet` keeps zero-pread access intact.
		delivered := map[string]any{
			"messageId":        msgID,
			"toConversationId": cid,
			"status":           "delivered",
			"createdAt":        strField(rec, "createdAt"),
			"deliveredAt":      stamp,
		}
		if fromCID != "" {
			delivered["fromConversationId"] = fromCID
		}
		if src != "" {
			delivered["source"] = src
		}
		if callRef := strField(rec, "senderCallRef"); callRef != "" {
			delivered["senderCallRef"] = callRef
		}
		if srcCallRef := strField(rec, "sourceCallRef"); srcCallRef != "" {
			delivered["sourceCallRef"] = srcCallRef
		}
		if ck := strField(rec, "coalesceKey"); ck != "" {
			delivered["coalesceKey"] = ck
		}
		if reqID := strField(rec, "requestId"); reqID != "" {
			delivered["requestId"] = reqID
		}
		if len(refs) > 0 {
			delivered["artifactRefs"] = slices.Clone(refs)
			if p := strField(rec, "producerCallRef"); p != "" {
				delivered["producerCallRef"] = p
			}
			if pm := extractStringMap(rec["producerCallRefs"]); len(pm) > 0 {
				delivered["producerCallRefs"] = pm
			}
			if om := extractStringMap(rec["artifactOrigins"]); len(om) > 0 {
				delivered["artifactOrigins"] = om
			}
		}
		inboxChanges = append(inboxChanges, storage.Change{
			ID:    records.InboxKey(cid, msgID),
			Value: delivered,
		})
	}

	contentBytes, _ := util.MarshalNoEscape(map[string]any{"items": items})
	meta := map[string]any{
		"itemCount":  len(items),
		"messageIds": drainedIDs,
	}
	if len(sources) > 0 {
		meta["sources"] = sources
	}
	if len(allArtifacts) > 0 {
		meta["artifactRefs"] = allArtifacts
	}

	eventMsg := map[string]any{
		"index":     nextMsgIndex,
		"role":      "event",
		"event":     records.EventConversationInboxDelivery,
		"content":   string(contentBytes),
		"meta":      meta,
		"createdAt": stamp,
	}
	if turnID != "" {
		eventMsg["turnId"] = turnID
	}
	if requestID != "" {
		eventMsg["requestId"] = requestID
	}

	evChange := storage.Change{
		ID:    records.MessageKey(cid, nextMsgIndex),
		Value: eventMsg,
	}
	return DrainedInbox{
		EventMessageChange: &evChange,
		InboxChanges:       inboxChanges,
		DrainedIDs:         drainedIDs,
		NextMsgIndex:       nextMsgIndex + 1,
	}
}

// CancelQueuedInboxChanges returns compact `status: "cancelled"` tombstones for every queued
// `conv:<cid>:inbox:*` record, stripping large `content`/`data`/`artifactRefs` payloads.
func CancelQueuedInboxChanges(ws map[string]any, cid, stamp string) []storage.Change {
	queued := LoadQueuedInbox(ws, cid)
	if len(queued) == 0 {
		return nil
	}
	if stamp == "" {
		stamp = util.NowISO()
	}
	changes := make([]storage.Change, 0, len(queued))
	for _, rec := range queued {
		msgID := strField(rec, "messageId")
		tombstone := records.CompactCancelledInbox(records.InboxRecord{
			MessageID:          msgID,
			FromConversationID: strField(rec, "fromConversationId"),
			Source:             strField(rec, "source"),
			ToConversationID:   cid,
			SenderCallRef:      strField(rec, "senderCallRef"),
			CoalesceKey:        strField(rec, "coalesceKey"),
			RequestID:          strField(rec, "requestId"),
			Status:             "queued",
			CreatedAt:          strField(rec, "createdAt"),
		}, stamp)
		changes = append(changes, storage.Change{
			ID:    records.InboxKey(cid, msgID),
			Value: tombstone,
		})
	}
	return changes
}
