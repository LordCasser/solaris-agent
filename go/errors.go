package solarisagent

import (
	"slices"

	internalerrors "github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// ServiceError is the stable public service error carrying an HTTP-neutral status hint
// and bounded structured diagnostic details.
type ServiceError = internalerrors.ServiceError

// ModelError represents a classified model wire/protocol failure.
type ModelError = internalerrors.ModelError

// UpstreamRawError captures bounded, unstripped raw upstream error evidence attached
// orthogonally to ModelError.Raw without altering persisted PublicDiagnostics contracts.
type UpstreamRawError = internalerrors.UpstreamRawError

// Diagnostic, raw error passthrough, and retry-after upper bounds enforced by PublicDiagnostics and ModelError.
const (
	MaxDiagnosticElapsedMS  = internalerrors.MaxDiagnosticElapsedMS
	MaxDiagnosticBytes      = internalerrors.MaxDiagnosticBytes
	MaxRetryAfterMS         = internalerrors.MaxRetryAfterMS
	MaxUpstreamMessageBytes = internalerrors.MaxUpstreamMessageBytes
	MaxRawErrorBodyBytes    = internalerrors.MaxRawErrorBodyBytes
	MaxRawErrorHeaderBytes  = internalerrors.MaxRawErrorHeaderBytes
	MaxRawErrorCauseBytes   = internalerrors.MaxRawErrorCauseBytes
)

// Frozen model error taxonomies and bounded diagnostic attribution tables.
var (
	RetryableModelCodes    = slices.Clone(internalerrors.RetryableModelCodes)
	NonRetryableModelCodes = slices.Clone(internalerrors.NonRetryableModelCodes)
	TransportSources       = slices.Clone(internalerrors.TransportSources)
	StatusSources          = slices.Clone(internalerrors.StatusSources)
	InvalidStreamReasons   = slices.Clone(internalerrors.InvalidStreamReasons)
)

// Error constructors, extractors, and diagnostic helpers.
var (
	NewServiceError    = internalerrors.NewService
	NewModelError      = internalerrors.NewModel
	InvalidStreamError = internalerrors.InvalidStreamError
	AsServiceError     = internalerrors.AsServiceError
	AsModelError       = internalerrors.AsModelError
	IsErrorCode        = internalerrors.IsCode
	ModelRetryable     = internalerrors.ModelRetryable
	PublicDiagnostics  = internalerrors.PublicDiagnostics
	IsSafeASCIIToken   = internalerrors.IsSafeASCIIToken
)
