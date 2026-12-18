package session

import (
	"context"
	"slices"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/collaboration"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
)

// WatchOptions configures Session.Watch and ConversationHandle.Watch.
type WatchOptions = observation.WatchOptions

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

// Watch subscribes to a live bounded WatchStream optionally preloaded with an atomic initial
// `snapshot` frame captured under SessionCore.mu (when `snapshot` is allowed by the event filter)
// so zero events between snapshot and subscription can be lost or duplicated.
//
// Validation order:
//  1. Checks session open (`503 session-closed`) before validating options or acquiring SessionCore.mu.
//  2. Validates WatchOptions and merges over server defaults (`400 invalid-input`) before acquiring SessionCore.mu.
//  3. Acquires SessionCore.mu to verify opts.ConversationID existence (`404 conversation-not-found`),
//     optionally project frame-0 snapshot, and register the WatchStream atomically.
func (s *Session) Watch(ctx context.Context, opts WatchOptions) (*observation.WatchStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil || s.core == nil || s.core.IsClosedOrClosing() {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}
	s.closeMu.Lock()
	closing := s.closeStarted
	s.closeMu.Unlock()
	if closing {
		return nil, errors.NewService("session-closed", 503, "", nil)
	}

	cfg, err := observation.ValidateAndResolveWatchOptions(opts, s.watchDefaults)
	if err != nil {
		return nil, err
	}

	var stream *observation.WatchStream
	err = s.core.WithState(ctx, func(st *host.SessionState) error {
		var snap map[string]any
		if cfg.AllowsType(observation.WatchEventTypeSnapshot) {
			var sErr error
			snap, sErr = observation.BuildWatchSnapshot(st, cfg.ConversationID)
			if sErr != nil {
				return sErr
			}
			s.overlayLiveDriverPhasesLocked(snap)
		} else if cfg.ConversationID != "" {
			if st.GetConversation(cfg.ConversationID) == nil {
				return errors.NewService("conversation-not-found", 404, "", map[string]any{
					"conversationId": cfg.ConversationID,
				})
			}
		}
		stream = s.watchHub.SubscribeWithConfig(cfg, snap)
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
