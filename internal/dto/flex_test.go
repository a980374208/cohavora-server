// SPDX-License-Identifier: Apache-2.0

package dto

import (
	"encoding/json"
	"testing"
)

type flexSample struct {
	Enabled  *FlexBool   `json:"enabled,omitempty"`
	Count    *FlexInt32  `json:"count,omitempty"`
	MaxUsers *FlexInt64  `json:"maxUsers,omitempty"`
	Title    *FlexString `json:"title,omitempty"`
	Direct   FlexBool    `json:"direct"`
}

func TestFlexUnmarshalBareAndWrapperAndMarshalBare(t *testing.T) {
	bareJSON := `{"enabled":false,"count":42,"maxUsers":9007199254740993,"title":"abc","direct":true}`
	var s1 flexSample
	if err := json.Unmarshal([]byte(bareJSON), &s1); err != nil {
		t.Fatalf("unmarshal bare JSON failed: %v", err)
	}
	if s1.Enabled == nil || s1.Enabled.Value != false ||
		s1.Count == nil || s1.Count.Value != 42 ||
		s1.MaxUsers == nil || s1.MaxUsers.Value != 9007199254740993 ||
		s1.Title == nil || s1.Title.Value != "abc" ||
		!s1.Direct.Value {
		t.Fatalf("unexpected bare decode: %+v", s1)
	}

	wrapperJSON := `{"enabled":{"value":true},"count":{"value":0},"maxUsers":{"value":"42"},"title":{"value":"hello"},"direct":{"value":false}}`
	var s2 flexSample
	if err := json.Unmarshal([]byte(wrapperJSON), &s2); err != nil {
		t.Fatalf("unmarshal wrapper JSON failed: %v", err)
	}
	if s2.Enabled == nil || !s2.Enabled.Value ||
		s2.Count == nil || s2.Count.Value != 0 ||
		s2.MaxUsers == nil || s2.MaxUsers.Value != 42 ||
		s2.Title == nil || s2.Title.Value != "hello" ||
		s2.Direct.Value {
		t.Fatalf("unexpected wrapper decode: %+v", s2)
	}

	// Marshal must emit bare JSON values even when using value struct fields.
	out, err := json.Marshal(flexSample{
		Enabled:  BoolPtr(true),
		Count:    Int32Ptr(7),
		MaxUsers: Int64Ptr(99),
		Title:    StringPtr("room"),
		Direct:   FlexBool{Value: true},
	})
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	const want = `{"enabled":true,"count":7,"maxUsers":99,"title":"room","direct":true}`
	if string(out) != want {
		t.Fatalf("marshal mismatch:\ngot:  %s\nwant: %s", string(out), want)
	}
}

func TestFlexEdgeCasesEmptyWrapperNullAndInvalidObjects(t *testing.T) {
	// Empty wrapper {} and null reset to zero values.
	var s flexSample
	if err := json.Unmarshal([]byte(`{"enabled":{},"count":null,"maxUsers":{},"title":{},"direct":null}`), &s); err != nil {
		t.Fatalf("unexpected error for empty wrapper/null: %v", err)
	}
	if s.Enabled == nil || s.Enabled.Value != false || s.Count != nil || s.MaxUsers == nil || s.MaxUsers.Value != 0 || s.Title == nil || s.Title.Value != "" {
		t.Fatalf("unexpected empty wrapper decode: %+v", s)
	}

	// Unexpected keys inside wrapper object must fail.
	for _, bad := range []string{
		`{"enabled":{"other":true}}`,
		`{"enabled":{"value":true,"extra":1}}`,
		`{"count":"not-a-num"}`,
		`{"maxUsers":"not-int64"}`,
		`{"title":123}`,
	} {
		var dst flexSample
		if err := json.Unmarshal([]byte(bad), &dst); err == nil {
			t.Fatalf("expected error for invalid payload %s", bad)
		}
	}
}
