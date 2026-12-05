// Package errors defines Solaris Go SDK's unified error contracts (*ServiceError, *ModelError),
// closed model failure taxonomies, and prose-free bounded diagnostic sanitizers (Layer 0, stdlib only).
package errors

import (
	"cmp"
	stderrors "errors"
	"maps"
)

// ServiceError is the stable public service error carrying an HTTP-neutral status hint
// and bounded structured location details (never raw payloads or upstream prose).
type ServiceError struct {
	Code         string
	Status       int
	Message      string
	Details      map[string]any
	Cause        error
	IsModelError bool
	RetryAfterMS *uint64
}

// NewService constructs a ServiceError with the given code, HTTP-neutral status hint,
// optional message (defaults to code via Error()), and optional details map.
func NewService(code string, status int, msg string, details map[string]any) *ServiceError {
	if status == 0 {
		if code == "cancelled" {
			status = 499
		} else {
			status = 400
		}
	}
	var clonedDetails map[string]any
	if details != nil {
		clonedDetails = maps.Clone(details)
	}
	return &ServiceError{
		Code:    code,
		Status:  status,
		Message: msg,
		Details: clonedDetails,
	}
}

// Error implements the error interface, returning Message if non-empty or Code otherwise.
func (e *ServiceError) Error() string {
	if e == nil {
		return ""
	}
	return cmp.Or(e.Message, e.Code)
}

// Unwrap returns the underlying cause for errors.Is / errors.As traversal.
func (e *ServiceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WithCause attaches an underlying error cause and returns the receiver for chaining.
func (e *ServiceError) WithCause(cause error) *ServiceError {
	e.Cause = cause
	return e
}

// WithDetails replaces the structured details map with a shallow copy and returns the receiver.
func (e *ServiceError) WithDetails(details map[string]any) *ServiceError {
	if details == nil {
		e.Details = nil
	} else {
		e.Details = maps.Clone(details)
	}
	return e
}

// WithRetryAfterMS attaches a bounded retry-after hint in milliseconds and returns the receiver.
func (e *ServiceError) WithRetryAfterMS(ms uint64) *ServiceError {
	v := ms
	e.RetryAfterMS = &v
	return e
}

// ModelError represents a classified model wire/protocol failure.
// Retry decisions belong to runtime/execution rather than the protocol adapter.
type ModelError struct {
	Code         string
	Message      string
	Details      map[string]any
	Retryable    bool
	RetryAfterMS *uint64
	Cause        error
}

// NewModel constructs a ModelError with the given code, retryability flag, optional message, and details.
func NewModel(code string, retryable bool, msg string, details map[string]any) *ModelError {
	var clonedDetails map[string]any
	if details != nil {
		clonedDetails = maps.Clone(details)
	}
	return &ModelError{
		Code:      code,
		Message:   msg,
		Details:   clonedDetails,
		Retryable: retryable,
	}
}

// Error implements the error interface, returning Message if non-empty or Code otherwise.
func (e *ModelError) Error() string {
	if e == nil {
		return ""
	}
	return cmp.Or(e.Message, e.Code)
}

// Unwrap returns the underlying cause for errors.Is / errors.As traversal.
func (e *ModelError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WithCause attaches an underlying error cause and returns the receiver.
func (e *ModelError) WithCause(cause error) *ModelError {
	e.Cause = cause
	return e
}

// WithRetryAfterMS attaches a bounded retry-after hint in milliseconds and returns the receiver.
func (e *ModelError) WithRetryAfterMS(ms uint64) *ModelError {
	v := ms
	e.RetryAfterMS = &v
	return e
}

// AsServiceError projects a ModelError into a ServiceError (status 503 if retryable, else 502)
// with IsModelError = true and Cause pointing to the ModelError so errors.As still recovers it.
func (e *ModelError) AsServiceError() *ServiceError {
	if e == nil {
		return nil
	}
	status := 502
	if e.Retryable {
		status = 503
	}
	var clonedDetails map[string]any
	if e.Details != nil {
		clonedDetails = maps.Clone(e.Details)
	}
	var retryAfter *uint64
	if e.RetryAfterMS != nil {
		v := *e.RetryAfterMS
		retryAfter = &v
	}
	return &ServiceError{
		Code:         e.Code,
		Status:       status,
		Message:      e.Message,
		Details:      clonedDetails,
		Cause:        e,
		IsModelError: true,
		RetryAfterMS: retryAfter,
	}
}

// AsServiceError extracts a *ServiceError from err's error chain.
func AsServiceError(err error) (*ServiceError, bool) {
	var target *ServiceError
	if stderrors.As(err, &target) {
		return target, true
	}
	return nil, false
}

// AsModelError extracts a *ModelError from err's error chain.
func AsModelError(err error) (*ModelError, bool) {
	var target *ModelError
	if stderrors.As(err, &target) {
		return target, true
	}
	return nil, false
}

// IsCode reports whether err carries a ServiceError or ModelError matching code.
func IsCode(err error, code string) bool {
	if err == nil {
		return false
	}
	if se, ok := AsServiceError(err); ok {
		return se.Code == code
	}
	if me, ok := AsModelError(err); ok {
		return me.Code == code
	}
	return false
}
