// SPDX-License-Identifier: Apache-2.0

package dto

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// FlexBool unmarshals either a bare JSON boolean or a protobuf BoolValue object {"value": ...},
// and always marshals as a bare JSON boolean.
type FlexBool struct {
	Value bool
}

// BoolPtr returns a pointer to a FlexBool initialized with v.
func BoolPtr(v bool) *FlexBool {
	return &FlexBool{Value: v}
}

func (m FlexBool) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.Value)
}

func (m *FlexBool) UnmarshalJSON(data []byte) error {
	inner, isNull, _, err := unwrapJSONValue(data)
	if err != nil {
		return err
	}
	if isNull {
		m.Value = false
		return nil
	}
	return json.Unmarshal(inner, &m.Value)
}

// FlexInt32 unmarshals a bare JSON number, quoted 32-bit integer string, or {"value": ...} object,
// and always marshals as a bare JSON number.
type FlexInt32 struct {
	Value int32
}

// Int32Ptr returns a pointer to a FlexInt32 initialized with v.
func Int32Ptr(v int32) *FlexInt32 {
	return &FlexInt32{Value: v}
}

func (m FlexInt32) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.Value)
}

func (m *FlexInt32) UnmarshalJSON(data []byte) error {
	inner, isNull, _, err := unwrapJSONValue(data)
	if err != nil {
		return err
	}
	if isNull {
		m.Value = 0
		return nil
	}
	if len(inner) > 0 && inner[0] == '"' {
		var s string
		if err := json.Unmarshal(inner, &s); err != nil {
			return err
		}
		v, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid int32 string %q: %w", s, err)
		}
		m.Value = int32(v)
		return nil
	}
	return json.Unmarshal(inner, &m.Value)
}

// FlexInt64 unmarshals a bare JSON number, quoted 64-bit integer string, or {"value": ...} object,
// and always marshals as a bare JSON number.
type FlexInt64 struct {
	Value int64
}

// Int64Ptr returns a pointer to a FlexInt64 initialized with v.
func Int64Ptr(v int64) *FlexInt64 {
	return &FlexInt64{Value: v}
}

func (m FlexInt64) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.Value)
}

func (m *FlexInt64) UnmarshalJSON(data []byte) error {
	inner, isNull, _, err := unwrapJSONValue(data)
	if err != nil {
		return err
	}
	if isNull {
		m.Value = 0
		return nil
	}
	if len(inner) > 0 && inner[0] == '"' {
		var s string
		if err := json.Unmarshal(inner, &s); err != nil {
			return err
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid int64 string %q: %w", s, err)
		}
		m.Value = v
		return nil
	}
	return json.Unmarshal(inner, &m.Value)
}

// FlexString unmarshals either a bare JSON string or a protobuf StringValue object {"value": ...},
// and always marshals as a bare JSON string.
type FlexString struct {
	Value string
}

// StringPtr returns a pointer to a FlexString initialized with v.
func StringPtr(v string) *FlexString {
	return &FlexString{Value: v}
}

func (m FlexString) MarshalJSON() ([]byte, error) {
	return json.Marshal(m.Value)
}

func (m *FlexString) UnmarshalJSON(data []byte) error {
	inner, isNull, _, err := unwrapJSONValue(data)
	if err != nil {
		return err
	}
	if isNull {
		m.Value = ""
		return nil
	}
	return json.Unmarshal(inner, &m.Value)
}

func unwrapJSONValue(data []byte) (inner []byte, isNull bool, isWrapper bool, err error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, false, false, errors.New("empty json value")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return nil, true, false, nil
	}
	if trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return nil, false, true, err
		}
		if len(obj) == 0 {
			return nil, true, true, nil
		}
		val, ok := obj["value"]
		if !ok || len(obj) != 1 {
			return nil, false, true, errors.New("wrapper object must contain only \"value\"")
		}
		valTrimmed := bytes.TrimSpace(val)
		if bytes.Equal(valTrimmed, []byte("null")) {
			return nil, false, true, errors.New("wrapper object \"value\" must not be null")
		}
		return valTrimmed, false, true, nil
	}
	return trimmed, false, false, nil
}
