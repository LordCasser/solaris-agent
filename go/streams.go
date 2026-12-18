package solarisagent

import (
	"context"
	"io"
	"iter"

	internalerrors "github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/observation"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/interaction"
)

// ==================== WatchStream (Handle 9/11) ====================

// WatchStream is an opaque bounded FIFO observation event stream backed by a
// dynamic per-subscriber ring buffer (default 128 items / 1 MiB, configurable
// within [1, 16_384] items and [1 KiB, 64 MiB] bytes, optional lossless
// causal-barrier delta coalescing, failing slow consumers with `503 slow-observer`).
type WatchStream struct {
	inner *observation.WatchStream
}

// Next blocks until the next WatchEvent is available, a terminal slow-observer
// error occurs, the stream closes cleanly (io.EOF), or ctx is cancelled.
func (s *WatchStream) Next(ctx context.Context) (WatchEvent, error) {
	if s == nil || s.inner == nil {
		return nil, io.EOF
	}
	return s.inner.Next(ctx)
}

// Events returns a Go 1.24 iter.Seq2 range iterator yielding (event, nil) pairs until
// clean close (stopping cleanly without yielding io.EOF), slow-observer failure, or
// context cancellation.
func (s *WatchStream) Events(ctx context.Context) iter.Seq2[WatchEvent, error] {
	if s == nil || s.inner == nil {
		return func(func(WatchEvent, error) bool) {}
	}
	return s.inner.Events(ctx)
}

// Close unregisters the stream, clears buffered items, and wakes blocked waiters idempotently.
func (s *WatchStream) Close() error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Close()
}

// ==================== InteractionChannel (Handle 10/11) ====================

// OpenInteractionRequest describes a new durable pending HITL interaction to persist.
type OpenInteractionRequest struct {
	ConversationID  string
	TurnID          string
	CallRef         string
	Kind            InteractionKind
	Payload         map[string]any
	Profile         *ProfileDefinition
	TimeoutMS       *uint64
	TimeoutBehavior InteractionTimeoutBehavior
}

// InteractionChannel is the opaque transport-agnostic, durable, non-destructive HITL
// pending-reply queue attached to a live Session.
type InteractionChannel struct {
	inner *interaction.InteractionChannel
}

func (ch *InteractionChannel) ensureOpen() error {
	if ch == nil || ch.inner == nil {
		return internalerrors.NewService("session-closed", 503, "", nil)
	}
	return nil
}

// OpenPending durably persists a new pending `ask_user` or `tool_approval` interaction
// with a bounded expiration timer.
func (ch *InteractionChannel) OpenPending(ctx context.Context, req OpenInteractionRequest) (*InteractionRecord, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	return ch.inner.OpenPending(ctx, interaction.OpenInteractionRequest{
		ConversationID:  req.ConversationID,
		TurnID:          req.TurnID,
		CallRef:         req.CallRef,
		Kind:            req.Kind,
		Payload:         req.Payload,
		Profile:         req.Profile,
		TimeoutMS:       req.TimeoutMS,
		TimeoutBehavior: req.TimeoutBehavior,
	})
}

// Resolve validates resolution, atomically settles the pending interaction as resolved,
// and notifies all waiters and subscribers.
func (ch *InteractionChannel) Resolve(ctx context.Context, interactionID string, resolution InteractionResolution) (*InteractionRecord, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	return ch.inner.Resolve(ctx, interactionID, resolution)
}

// ListPending returns a pure non-destructive snapshot of currently pending interactions
// matching filter, sorted deterministically by (CreatedAt ASC, InteractionID ASC).
func (ch *InteractionChannel) ListPending(ctx context.Context, filter InteractionFilter) ([]InteractionRecord, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	return ch.inner.ListPending(ctx, filter)
}

// ListAll returns a pure non-destructive snapshot of all live interactions (pending and settled)
// matching filter.
func (ch *InteractionChannel) ListAll(ctx context.Context, filter InteractionFilter) ([]InteractionRecord, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	return ch.inner.ListAll(ctx, filter)
}

// Get fetches a single interaction record by ID without modifying its state.
func (ch *InteractionChannel) Get(ctx context.Context, interactionID string) (*InteractionRecord, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	return ch.inner.Get(ctx, interactionID)
}

// Subscribe creates a replayable, bounded ring-queue subscription over interaction
// lifecycle transitions (`pending`, `resolved`, `expired`, `cancelled`).
func (ch *InteractionChannel) Subscribe(ctx context.Context, opts InteractionSubscribeOptions) (*InteractionSubscription, error) {
	if err := ch.ensureOpen(); err != nil {
		return nil, err
	}
	sub, err := ch.inner.Subscribe(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &InteractionSubscription{inner: sub}, nil
}

// ==================== InteractionSubscription (Handle 11/11) ====================

// InteractionSubscription is an opaque bounded, replayable stream of HITL interaction
// lifecycle transitions.
type InteractionSubscription struct {
	inner *interaction.InteractionSubscription
}

// Next returns the next interaction lifecycle record, io.EOF when closed and drained,
// or ctx.Err() if ctx cancels while waiting.
func (s *InteractionSubscription) Next(ctx context.Context) (InteractionRecord, error) {
	if s == nil || s.inner == nil {
		return InteractionRecord{}, io.EOF
	}
	return s.inner.Next(ctx)
}

// Events returns a Go 1.24 iter.Seq2 range iterator yielding interaction lifecycle transitions.
func (s *InteractionSubscription) Events(ctx context.Context) iter.Seq2[InteractionRecord, error] {
	if s == nil || s.inner == nil {
		return func(func(InteractionRecord, error) bool) {}
	}
	return s.inner.Events(ctx)
}

// Close closes the subscription idempotently and wakes any blocked Next callers.
func (s *InteractionSubscription) Close() error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Close()
}
