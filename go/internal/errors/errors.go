// Package errors defines Solaris Go SDK's unified error contracts (*ServiceError, *ModelError),
// closed model failure taxonomies, and bounded diagnostic sanitizers (Layer 0, stdlib only).
package errors

import (
	"bytes"
	"cmp"
	"encoding/json"
	stderrors "errors"
	"maps"
	"reflect"
	"slices"
)

// ServiceError is the stable public service error carrying an HTTP-neutral status hint
// and bounded structured diagnostic details.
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

// UpstreamRawError captures bounded, unstripped raw upstream error evidence attached orthogonally
// to ModelError.Raw without altering persisted ModelError.Details or PublicDiagnostics contracts.
type UpstreamRawError struct {
	HTTPStatus  *int
	ContentType string
	RetryAfter  string
	RequestID   string
	Body        string
	Truncated   bool
	JSON        any
	Cause       string
}

// Clone returns an independent deep copy of r, or nil when r is nil.
func (r *UpstreamRawError) Clone() *UpstreamRawError {
	if r == nil {
		return nil
	}
	cp := *r
	if r.HTTPStatus != nil {
		st := *r.HTTPStatus
		cp.HTTPStatus = &st
	}
	if r.JSON != nil {
		cp.JSON = deepCloneRawValue(r.JSON)
	}
	return &cp
}

func deepCloneRawValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case map[string]any:
		if x == nil {
			return nil
		}
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = deepCloneRawValue(val)
		}
		return out
	case []any:
		if x == nil {
			return nil
		}
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = deepCloneRawValue(item)
		}
		return out
	case []map[string]any:
		if x == nil {
			return nil
		}
		out := make([]map[string]any, len(x))
		for i, item := range x {
			if item == nil {
				continue
			}
			m := make(map[string]any, len(item))
			for k, val := range item {
				m[k] = deepCloneRawValue(val)
			}
			out[i] = m
		}
		return out
	case []string:
		return slices.Clone(x)
	case []byte:
		return bytes.Clone(x)
	case map[string]string:
		return maps.Clone(x)
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64, json.Number:
		return v
	default:
		rv := reflect.ValueOf(v)
		if !rv.IsValid() {
			return nil
		}
		return deepCloneRawReflect(rv).Interface()
	}
}

func deepCloneRawReflect(rv reflect.Value) reflect.Value {
	if !rv.IsValid() {
		return rv
	}
	switch rv.Kind() {
	case reflect.Interface:
		if rv.IsNil() {
			return reflect.Zero(rv.Type())
		}
		cloned := deepCloneRawReflect(rv.Elem())
		out := reflect.New(rv.Type()).Elem()
		out.Set(cloned)
		return out
	case reflect.Slice:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		for i := range rv.Len() {
			out.Index(i).Set(deepCloneRawReflect(rv.Index(i)))
		}
		return out
	case reflect.Map:
		if rv.IsNil() {
			return rv
		}
		out := reflect.MakeMapWithSize(rv.Type(), rv.Len())
		for iter := rv.MapRange(); iter.Next(); {
			out.SetMapIndex(iter.Key(), deepCloneRawReflect(iter.Value()))
		}
		return out
	case reflect.Array:
		out := reflect.New(rv.Type()).Elem()
		for i := range rv.Len() {
			out.Index(i).Set(deepCloneRawReflect(rv.Index(i)))
		}
		return out
	default:
		return rv
	}
}

// ModelError represents a classified model wire/protocol failure.
// Retry decisions belong to runtime/execution rather than the protocol adapter.
type ModelError struct {
	Code         string
	Message      string
	Details      map[string]any
	Raw          *UpstreamRawError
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

// WithRaw attaches a deep copy of bounded upstream raw error evidence and returns the receiver.
func (e *ModelError) WithRaw(raw *UpstreamRawError) *ModelError {
	if e == nil {
		return nil
	}
	e.Raw = raw.Clone()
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
