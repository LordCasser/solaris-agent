// Package definitions holds pure-data declarative SDK contracts, constants, validators,
// and factories for Providers, Profiles, Tools, MCP tool sources, and Agent Skills (Layer 1).
//
// Layer 1 strictly forbids OS, network, process, or syscall I/O imports.
package definitions

import (
	"bytes"
	"encoding/json"

	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// OverrideState distinguishes omitted (Unspecified), explicit null (Clear), and explicit value (Set).
type OverrideState uint8

const (
	// OverrideUnspecified is the zero value: the caller omitted the field.
	OverrideUnspecified OverrideState = 0
	// OverrideClear represents an explicit JSON null clearing the target field.
	OverrideClear OverrideState = 1
	// OverrideSet represents an explicit non-null value.
	OverrideSet OverrideState = 2
)

// Override is a three-state patch value compatible with Go 1.24 `json:",omitzero"`.
// Its zero value is OverrideUnspecified so omitted fields are cleanly skipped during JSON encoding.
type Override[T any] struct {
	state OverrideState
	val   T
}

// Unspecified returns an Override in the OverrideUnspecified state.
func Unspecified[T any]() Override[T] {
	return Override[T]{state: OverrideUnspecified}
}

// Clear returns an Override in the OverrideClear state (serializes as JSON null).
func Clear[T any]() Override[T] {
	return Override[T]{state: OverrideClear}
}

// Set returns an Override holding an explicit value v.
func Set[T any](v T) Override[T] {
	return Override[T]{state: OverrideSet, val: v}
}

// State returns the override's three-way state.
func (o Override[T]) State() OverrideState {
	return o.state
}

// Value returns the wrapped value and true when State() == OverrideSet, or the zero value and false otherwise.
func (o Override[T]) Value() (T, bool) {
	if o.state != OverrideSet {
		var zero T
		return zero, false
	}
	return o.val, true
}

// IsZero reports whether the override is unspecified, enabling Go 1.24 `json:",omitzero"`.
func (o Override[T]) IsZero() bool {
	return o.state == OverrideUnspecified
}

// MarshalJSON encodes OverrideSet as its wrapped JSON value and OverrideClear (or Unspecified
// when marshaled directly without omitzero) as JSON null.
func (o Override[T]) MarshalJSON() ([]byte, error) {
	if o.state != OverrideSet {
		return []byte("null"), nil
	}
	return json.Marshal(o.val)
}

// UnmarshalJSON decodes explicit JSON null into OverrideClear and any other value into OverrideSet.
// When the enclosing JSON object omits the field, UnmarshalJSON is not invoked and the field stays OverrideUnspecified.
func (o *Override[T]) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		var zero T
		o.state = OverrideClear
		o.val = zero
		return nil
	}
	var v T
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return err
	}
	o.state = OverrideSet
	o.val = v
	return nil
}

// MetadataOverrideState distinguishes parent metadata inheritance, explicit clearing, and replacement.
type MetadataOverrideState uint8

const (
	// MetadataInherit inherits parent conversation metadata read-only (zero value).
	MetadataInherit MetadataOverrideState = 0
	// MetadataClear explicitly clears child conversation metadata.
	MetadataClear MetadataOverrideState = 1
	// MetadataSet binds a custom metadata object on the child conversation.
	MetadataSet MetadataOverrideState = 2
)

// MetadataOverride is a three-state metadata directive returned inside SpawnResolution.
type MetadataOverride struct {
	state MetadataOverrideState
	val   map[string]any
}

// InheritMetadata returns a MetadataOverride that inherits parent metadata.
func InheritMetadata() MetadataOverride {
	return MetadataOverride{state: MetadataInherit}
}

// ClearMetadata returns a MetadataOverride that explicitly clears metadata.
func ClearMetadata() MetadataOverride {
	return MetadataOverride{state: MetadataClear}
}

// SetMetadata returns a MetadataOverride holding a deep-cloned copy of m.
func SetMetadata(m map[string]any) MetadataOverride {
	var cloned map[string]any
	if m != nil {
		cloned, _ = util.DeepCloneJSON(m).(map[string]any)
	}
	return MetadataOverride{state: MetadataSet, val: cloned}
}

// State returns the metadata override's three-way state.
func (m MetadataOverride) State() MetadataOverrideState {
	return m.state
}

// Value returns a deep copy of the metadata object and true when State() == MetadataSet.
func (m MetadataOverride) Value() (map[string]any, bool) {
	if m.state != MetadataSet {
		return nil, false
	}
	if m.val == nil {
		return nil, true
	}
	cloned, _ := util.DeepCloneJSON(m.val).(map[string]any)
	return cloned, true
}

// IsZero reports whether the override is MetadataInherit, enabling `json:",omitzero"`.
func (m MetadataOverride) IsZero() bool {
	return m.state == MetadataInherit
}

// MarshalJSON encodes MetadataSet as its JSON object and MetadataClear as null.
func (m MetadataOverride) MarshalJSON() ([]byte, error) {
	if m.state != MetadataSet {
		return []byte("null"), nil
	}
	return json.Marshal(m.val)
}

// UnmarshalJSON decodes explicit JSON null into MetadataClear and an object into MetadataSet.
func (m *MetadataOverride) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		m.state = MetadataClear
		m.val = nil
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	m.state = MetadataSet
	m.val = obj
	return nil
}
