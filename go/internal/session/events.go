package session

import (
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/internal/observation"
	"github.com/LordCasser/solaris-agent/go/internal/records"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/internal/runtime/host"
)

// WatchOptions configures Session.Watch and ConversationHandle.Watch.
type WatchOptions struct {
	// ConversationID optionally filters WatchEvents to a single conversation.
	// Empty string subscribes to all conversations in the session.
	ConversationID string
}

// PostToInboxOptions configures Session.PostToInbox and ConversationHandle.PostToInbox.
// Zero legacy aliases: replaces removed `PostEventOptions`.
type PostToInboxOptions struct {
	ConversationID     string
	FromConversationID string
	Source             string
	Content            string
	Data               map[string]any
	ArtifactRefs       []string
	CoalesceKey        string
	HasCoalesceKey     bool
	Wake               records.PostToInboxWakeMode
	RequestID          string
	HasRequestID       bool
}

// Watch subscribes to a live WatchStream preloaded with an atomic initial `snapshot` frame
// captured under SessionCore.mu so zero events between snapshot and subscription can be lost
// or duplicated. Returns `404 conversation-not-found` if opts.ConversationID does not exist.
func (s *Session) Watch(ctx context.Context, opts WatchOptions) (*observation.WatchStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var stream *observation.WatchStream
	err := s.core.WithState(ctx, func(st *host.SessionState) error {
		snap, sErr := observation.BuildWatchSnapshot(st, opts.ConversationID)
		if sErr != nil {
			return sErr
		}
		s.overlayLiveDriverPhasesLocked(snap)
		commitSeq := st.Journal.Seq()
		stream = s.watchHub.SubscribeConversation(opts.ConversationID, snap, commitSeq)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// PostToInbox durably writes an inbox message (`conv:<cid>:inbox:<msgId>`) to opts.ConversationID
// (empty defaults to current foreground conversation) with v7 idempotency (`conv:<cid>:event-req:<rid>`),
// coalescing, artifact transfer validation, 3-state wake (`always` | `if_active` | `never`),
// paused/`ask_user` protection, and strict `409 target-closed` rejection on closed/closing targets.
func (s *Session) PostToInbox(ctx context.Context, opts PostToInboxOptions) (*collaboration.PostToInboxResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	targetCID := opts.ConversationID
	if targetCID == "" {
		if err := s.core.WithState(ctx, func(st *host.SessionState) error {
			targetCID = s.core.ForegroundConversationIDLocked(st)
			return nil
		}); err != nil {
			return nil, err
		}
	}

	collabOpts := collaboration.PostToInboxOptions{
		ToConversationID:       targetCID,
		FromConversationID:     opts.FromConversationID,
		Source:                 opts.Source,
		Content:                opts.Content,
		Data:                   cloneMap(opts.Data),
		ArtifactRefs:           slices.Clone(opts.ArtifactRefs),
		CoalesceKey:            opts.CoalesceKey,
		HasCoalesceKey:         opts.HasCoalesceKey || opts.CoalesceKey != "",
		Wake:                   opts.Wake,
		RequestID:              opts.RequestID,
		HasRequestID:           opts.HasRequestID || opts.RequestID != "",
		RejectWithTargetClosed: true,
		CheckCompatible:        true,
	}

	res, err := collaboration.ExecutePostToInbox(ctx, s.core, s.BuildCollaborationHost(), collabOpts)
	if err != nil {
		return nil, err
	}
	s.OnIdleChange()
	return &res, nil
}
