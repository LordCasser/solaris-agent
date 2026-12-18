package observation

import (
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
)

// BranchSummary is a zero-pread read-only timeline branch topology descriptor sorted by
// (CreatedSeq ASC, BranchID ASCII ASC).
type BranchSummary struct {
	BranchID   string `json:"branchId"`
	Head       string `json:"head"`
	BaseHead   string `json:"baseHead"`
	HeadSeq    uint64 `json:"headSeq"`
	BaseSeq    uint64 `json:"baseSeq"`
	CreatedSeq uint64 `json:"createdSeq"`
	Frozen     bool   `json:"frozen"`
	IsCurrent  bool   `json:"isCurrent"`
}

// ToMap converts BranchSummary into its canonical JSON object map.
func (b BranchSummary) ToMap() map[string]any {
	return map[string]any{
		"branchId":   b.BranchID,
		"head":       b.Head,
		"baseHead":   b.BaseHead,
		"headSeq":    b.HeadSeq,
		"baseSeq":    b.BaseSeq,
		"createdSeq": b.CreatedSeq,
		"frozen":     b.Frozen,
		"isCurrent":  b.IsCurrent,
	}
}

type resolvedBranch struct {
	branchID   string
	branchSeqs map[uint64]struct{} // nil when active branch
	visSeqs    map[uint64]struct{} // full visible seq set even on active branch (for accounting requests)
	timeline   *records.TimelineIndex
	isActive   bool
}

func resolveBranchView(j *storage.Journal, branchID string) (resolvedBranch, error) {
	if j == nil {
		return resolvedBranch{}, errors.NewService("session-closed", 503, "", nil)
	}
	tl, err := j.Timeline()
	if err != nil {
		return resolvedBranch{}, err
	}
	if tl.Current == nil && branchID == "" {
		return resolvedBranch{
			timeline: tl,
			isActive: true,
		}, nil
	}
	vis, err := records.Visible(tl, branchID, "")
	if err != nil {
		return resolvedBranch{}, err
	}
	if vis == nil {
		return resolvedBranch{}, errors.NewService("branch-not-found", 404, "", map[string]any{
			"branchId": branchID,
		})
	}
	isActive := branchID == "" || (tl.Current != nil && tl.Current.BranchID == vis.BranchID)
	var filterSeqs map[uint64]struct{}
	if !isActive {
		filterSeqs = vis.Seqs
	}
	return resolvedBranch{
		branchID:   vis.BranchID,
		branchSeqs: filterSeqs,
		visSeqs:    vis.Seqs,
		timeline:   tl,
		isActive:   isActive,
	}, nil
}

func resolveConversationInBranch(
	j *storage.Journal,
	requestedCID string,
	branchSeqs map[uint64]struct{},
) (string, error) {
	cid := requestedCID
	if cid == "" {
		var meta map[string]any
		if branchSeqs == nil {
			meta, _ = j.WorkingSet()[records.SessionMetaKey].(map[string]any)
		} else {
			raw, err := j.GetRecordInBranch(records.SessionMetaKey, branchSeqs)
			if err != nil {
				return "", err
			}
			meta, _ = raw.(map[string]any)
		}
		cid = records.ForegroundConversationIDFromMeta(meta)
	}

	var exists bool
	if branchSeqs == nil {
		conv, ok := j.WorkingSet()[records.ConversationKey(cid)].(map[string]any)
		exists = ok && conv != nil
	} else {
		raw, err := j.GetRecordInBranch(records.ConversationKey(cid), branchSeqs)
		if err != nil {
			return "", err
		}
		conv, ok := raw.(map[string]any)
		exists = ok && conv != nil
	}
	if !exists {
		return "", errors.NewService("conversation-not-found", 404, "", map[string]any{
			"conversationId": cid,
		})
	}
	return cid, nil
}

// ResolveArtifactsDir resolves the content-addressed artifacts directory for j,
// preferring explicit when non-empty and otherwise matching per-session-dir (`artifacts/`)
// or flat (`<stem>.artifacts/`) layouts from j.Path().
func ResolveArtifactsDir(j *storage.Journal, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if j == nil || j.Path() == "" {
		return ""
	}
	dir := filepath.Dir(j.Path())
	base := filepath.Base(j.Path())
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	perSessionCandidate := filepath.Join(dir, "artifacts")
	flatCandidate := filepath.Join(dir, stem+".artifacts")

	if base == storage.DefaultJournalFile {
		if _, err := os.Lstat(perSessionCandidate); err == nil {
			return perSessionCandidate
		}
		if _, err := os.Lstat(flatCandidate); err == nil {
			return flatCandidate
		}
		return perSessionCandidate
	}
	if _, err := os.Lstat(flatCandidate); err == nil {
		return flatCandidate
	}
	if _, err := os.Lstat(perSessionCandidate); err == nil {
		return perSessionCandidate
	}
	return flatCandidate
}

// Branches returns all active and frozen timeline branches sorted strictly by
// (CreatedSeq ASC, BranchID ASCII ASC) with zero journal body preads.
func Branches(j *storage.Journal) ([]BranchSummary, error) {
	if j == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	tl, err := j.Timeline()
	if err != nil {
		return nil, err
	}
	var currentBID string
	if tl.Current != nil {
		currentBID = tl.Current.BranchID
	}

	out := make([]BranchSummary, 0, len(tl.Branches))
	for bid, br := range tl.Branches {
		headNode, okHead := tl.Nodes[br.Head]
		baseNode, okBase := tl.Nodes[br.BaseHead]
		if !okHead || !okBase {
			return nil, errors.NewService("corrupt-session", 503, "", nil)
		}
		out = append(out, BranchSummary{
			BranchID:   bid,
			Head:       br.Head,
			BaseHead:   br.BaseHead,
			HeadSeq:    headNode.Seq,
			BaseSeq:    baseNode.Seq,
			CreatedSeq: br.CreatedSeq,
			Frozen:     br.Frozen,
			IsCurrent:  currentBID != "" && bid == currentBID,
		})
	}
	slices.SortFunc(out, func(a, b BranchSummary) int {
		if c := cmp.Compare(a.CreatedSeq, b.CreatedSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.BranchID, b.BranchID)
	})
	return out, nil
}

// TurnsInBranch returns all turns for conversationID visible in branchID sorted by
// (createdAt ASC, turnId ASC). When conversationID is empty, resolves the target branch's
// foregroundConversationId. Failed turns receive read-time 15-code `retryable` and top-level
// `details` projection via ReadTimeTurnProjection (never persisted to journal).
func TurnsInBranch(j *storage.Journal, branchID, conversationID string) ([]map[string]any, error) {
	resolved, err := resolveBranchView(j, branchID)
	if err != nil {
		return nil, err
	}
	cid, err := resolveConversationInBranch(j, conversationID, resolved.branchSeqs)
	if err != nil {
		return nil, err
	}
	rawTurns, err := j.LoadConversationTurnsInBranch(cid, resolved.branchSeqs)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(rawTurns))
	for _, turn := range rawTurns {
		out = append(out, ReadTimeTurnProjection(turn))
	}
	return out, nil
}

// UsageQuery computes the zero-pread `usage-statistics@1.0.0` report across physical attempts
// indexed in j's SecondaryMetaIndex, delegating to records.ProjectUsageFromAttempts
// (`503 corrupt-session` on conflict/malformed, `503 usage-overflow` on > 2^53 - 1).
func UsageQuery(j *storage.Journal, query records.UsageQuery) (*records.UsageReport, error) {
	if j == nil {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	return j.ProjectUsage(query)
}

// ConfirmedSessionTokensLowerBound computes the independent confirmed input+output token
// lower bound across physical attempts for maxSessionTokens enforcement.
func ConfirmedSessionTokensLowerBound(j *storage.Journal) (uint64, error) {
	if j == nil {
		return 0, errors.NewService("session-closed", 503, "", nil)
	}
	return j.ConfirmedSessionTokensLowerBound()
}
