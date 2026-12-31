// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/apiresp"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

func TestFrozenErrorCodesAndHelpers(t *testing.T) {
	frozen := []struct {
		name string
		got  int
		want int
	}{
		{"NoError", errs.NoError, 0},
		{"ServerInternalError", errs.ServerInternalError, 500},
		{"UnknownCode", errs.UnknownCode, 1000},
		{"ArgsError", errs.ArgsError, 1001},
		{"NoPermissionError", errs.NoPermissionError, 1002},
		{"DuplicateKeyError", errs.DuplicateKeyError, 1003},
		{"RecordNotFoundError", errs.RecordNotFoundError, 1004},
		{"UserIDNotFoundError", errs.UserIDNotFoundError, 1101},
		{"RegisteredAlreadyError", errs.RegisteredAlreadyError, 1102},
		{"GroupIDNotFoundError", errs.GroupIDNotFoundError, 1201},
		{"GroupIDExisted", errs.GroupIDExisted, 1202},
		{"TokenExpiredError", errs.TokenExpiredError, 1501},
		{"TokenInvalidError", errs.TokenInvalidError, 1502},
		{"TokenMalformedError", errs.TokenMalformedError, 1503},
		{"TokenNotValidYetError", errs.TokenNotValidYetError, 1504},
		{"TokenUnknownError", errs.TokenUnknownError, 1505},
		{"TokenKickedError", errs.TokenKickedError, 1506},
		{"TokenNotExistError", errs.TokenNotExistError, 1507},

		{"HasRegistered", errs.HasRegistered, 100001},
		{"PasswordErr", errs.PasswordErr, 100002},
		{"NotFoundAccountErr", errs.NotFoundAccountErr, 100003},
		{"NotFoundUserTokenErr", errs.NotFoundUserTokenErr, 100004},
		{"KickOffMeetingError", errs.KickOffMeetingError, 100010},
		{"RefreshTokenInvalidError", errs.RefreshTokenInvalidError, 100011},
		{"AccountDisabledError", errs.AccountDisabledError, 100012},
		{"PasswordChangedError", errs.PasswordChangedError, 100013},
		{"SessionRevokedError", errs.SessionRevokedError, 100014},
		{"RefreshTokenExpiredError", errs.RefreshTokenExpiredError, 100015},
		{"RefreshTokenReuseError", errs.RefreshTokenReuseError, 100016},

		{"MeetingUserLimitError", errs.MeetingUserLimitError, 200001},
		{"MeetingPasswordError", errs.MeetingPasswordError, 200002},
		{"MeetingAuthCheckError", errs.MeetingAuthCheckError, 200003},
		{"MeetingCompleteError", errs.MeetingCompleteError, 200004},
		{"MeetingAgentAlreadyOnlineError", errs.MeetingAgentAlreadyOnlineError, 200005},
		{"MeetingAgentClaimBusyError", errs.MeetingAgentClaimBusyError, 200006},

		{"ContactBlockedError", errs.ContactBlockedError, 300001},
		{"ContactRequestNotFoundError", errs.ContactRequestNotFoundError, 300002},
		{"ContactRequestAlreadyHandledError", errs.ContactRequestAlreadyHandledError, 300003},
		{"ContactNotFoundError", errs.ContactNotFoundError, 300004},
		{"DepartmentNotFoundError", errs.DepartmentNotFoundError, 300005},

		{"CallBusyError", errs.CallBusyError, 310001},
		{"CallNotFoundError", errs.CallNotFoundError, 310002},
		{"CallAlreadyEndedError", errs.CallAlreadyEndedError, 310003},
		{"CallPermissionDeniedError", errs.CallPermissionDeniedError, 310004},

		{"GuildNotFoundError", errs.GuildNotFoundError, 320001},
		{"GuildInviteInvalidError", errs.GuildInviteInvalidError, 320002},
		{"GuildPermissionDeniedError", errs.GuildPermissionDeniedError, 320003},
		{"ChannelNotFoundError", errs.ChannelNotFoundError, 320004},
		{"VoiceChannelFullError", errs.VoiceChannelFullError, 320005},
		{"DmBlockedByPrivacyError", errs.DmBlockedByPrivacyError, 320006},
		{"GuildOwnerCannotLeaveError", errs.GuildOwnerCannotLeaveError, 320007},
		{"ChannelPasswordError", errs.ChannelPasswordError, 320008},

		{"DatabaseError", errs.DatabaseError, 900002},
		{"NetworkError", errs.NetworkError, 900004},
		{"DataError", errs.DataError, 900007},
	}

	seenValues := make(map[int]string, len(frozen))
	for _, item := range frozen {
		if item.got != item.want {
			t.Errorf("code %s = %d, want %d", item.name, item.got, item.want)
		}
		if prev, dup := seenValues[item.got]; dup {
			t.Errorf("duplicate error code %d shared by %s and %s", item.got, prev, item.name)
		}
		seenValues[item.got] = item.name
	}

	ce := errs.NewCodeError(errs.ArgsError, "deviceID required")
	if got := errs.ExtractCode(ce); got != errs.ArgsError {
		t.Fatalf("ExtractCode(NewCodeError) = %d, want %d", got, errs.ArgsError)
	}
	if !errs.IsCode(ce, errs.ArgsError) || errs.IsCode(ce, errs.NoPermissionError) {
		t.Fatalf("IsCode mismatch on direct CodeError")
	}
	wrapped := fmt.Errorf("request validation: %w", ce)
	if got := errs.ExtractCode(wrapped); got != errs.ArgsError {
		t.Fatalf("ExtractCode(wrapped) = %d, want %d", got, errs.ArgsError)
	}
	if !errs.IsCode(wrapped, errs.ArgsError) {
		t.Fatalf("IsCode(wrapped, ArgsError) = false, want true")
	}
	if errs.IsCode(nil, errs.ArgsError) {
		t.Fatalf("IsCode(nil, ArgsError) = true, want false")
	}
	if got := errs.ExtractCode(errors.New("untyped error")); got == errs.NoError {
		t.Fatalf("ExtractCode(untyped error) = 0, want non-zero")
	}
}

func TestAPIResponseEnvelopeJSON(t *testing.T) {
	full := apiresp.Response{
		ErrCode: errs.ArgsError,
		ErrMsg:  "invalid argument",
		ErrDlt:  "deviceID is required",
		Data:    map[string]string{"field": "deviceID"},
	}
	rawFull, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("Marshal full response: %v", err)
	}
	var fullMap map[string]any
	if err := json.Unmarshal(rawFull, &fullMap); err != nil {
		t.Fatalf("Unmarshal full response: %v", err)
	}
	if len(fullMap) != 4 {
		t.Fatalf("full response keys = %v, want exactly 4 keys", fullMap)
	}
	for _, key := range []string{"errCode", "errMsg", "errDlt", "data"} {
		if _, ok := fullMap[key]; !ok {
			t.Fatalf("missing expected JSON key %q in %s", key, rawFull)
		}
	}

	rawNil, err := json.Marshal(apiresp.Success(nil))
	if err != nil {
		t.Fatalf("Marshal Success(nil): %v", err)
	}
	var nilMap map[string]any
	if err := json.Unmarshal(rawNil, &nilMap); err != nil {
		t.Fatalf("Unmarshal Success(nil): %v", err)
	}
	codeVal, hasCode := nilMap["errCode"]
	if !hasCode || codeVal != float64(0) {
		t.Fatalf("Success(nil) errCode = (%v, %v), want (0, true) in %s", codeVal, hasCode, rawNil)
	}
	if _, hasData := nilMap["data"]; hasData {
		t.Fatalf("Success(nil) unexpectedly serialized data field: %s", rawNil)
	}
	for key, val := range nilMap {
		switch key {
		case "errCode":
		case "errMsg", "errDlt":
			if s, ok := val.(string); !ok || s != "" {
				t.Fatalf("Success(nil) %s = %#v, want empty or omitted", key, val)
			}
		default:
			t.Fatalf("unexpected JSON key %q in Success(nil): %s", key, rawNil)
		}
	}

	rawOK, err := json.Marshal(apiresp.Success(map[string]string{"status": "ok"}))
	if err != nil {
		t.Fatalf("Marshal Success(payload): %v", err)
	}
	var okMap map[string]any
	if err := json.Unmarshal(rawOK, &okMap); err != nil {
		t.Fatalf("Unmarshal Success(payload): %v", err)
	}
	if okMap["errCode"] != float64(0) {
		t.Fatalf("Success(payload) errCode = %v, want 0", okMap["errCode"])
	}
	dataObj, hasData := okMap["data"].(map[string]any)
	if !hasData || dataObj["status"] != "ok" {
		t.Fatalf("Success(payload) data = %#v, want {status:ok}", okMap["data"])
	}

	rawErr, err := json.Marshal(apiresp.FromError(errs.NewCodeError(errs.MeetingPasswordError, "wrong password")))
	if err != nil {
		t.Fatalf("Marshal FromError: %v", err)
	}
	var errMap map[string]any
	if err := json.Unmarshal(rawErr, &errMap); err != nil {
		t.Fatalf("Unmarshal FromError: %v", err)
	}
	if errMap["errCode"] != float64(errs.MeetingPasswordError) {
		t.Fatalf("FromError errCode = %v, want %d", errMap["errCode"], errs.MeetingPasswordError)
	}
	if msg, _ := errMap["errMsg"].(string); msg == "" {
		t.Fatalf("FromError expected non-empty errMsg, got %s", rawErr)
	}
	if _, hasData := errMap["data"]; hasData {
		t.Fatalf("FromError unexpectedly serialized data field: %s", rawErr)
	}

	rawPlainErr, err := json.Marshal(apiresp.FromError(errors.New("unexpected failure")))
	if err != nil {
		t.Fatalf("Marshal FromError(plain): %v", err)
	}
	var plainMap map[string]any
	if err := json.Unmarshal(rawPlainErr, &plainMap); err != nil {
		t.Fatalf("Unmarshal FromError(plain): %v", err)
	}
	if plainCode, _ := plainMap["errCode"].(float64); plainCode == 0 {
		t.Fatalf("FromError(plain) errCode = 0, want non-zero in %s", rawPlainErr)
	}
	if _, hasData := plainMap["data"]; hasData {
		t.Fatalf("FromError(plain) unexpectedly serialized data field: %s", rawPlainErr)
	}
}

type flexRequestEnvelope struct {
	Flag   *dto.FlexBool   `json:"flag,omitempty"`
	Count  *dto.FlexInt32  `json:"count,omitempty"`
	BigNum *dto.FlexInt64  `json:"bigNum,omitempty"`
	Label  *dto.FlexString `json:"label,omitempty"`
}

func TestFlexTypesJSONUnmarshal(t *testing.T) {
	t.Run("missing_keys_remain_nil", func(t *testing.T) {
		var req flexRequestEnvelope
		if err := json.Unmarshal([]byte(`{}`), &req); err != nil {
			t.Fatalf("Unmarshal {} failed: %v", err)
		}
		if req.Flag != nil || req.Count != nil || req.BigNum != nil || req.Label != nil {
			t.Fatalf("expected all nil pointers, got %+v", req)
		}
	})

	t.Run("explicit_null_remains_nil", func(t *testing.T) {
		var req flexRequestEnvelope
		if err := json.Unmarshal([]byte(`{"flag":null,"count":null,"bigNum":null,"label":null}`), &req); err != nil {
			t.Fatalf("Unmarshal nulls failed: %v", err)
		}
		if req.Flag != nil || req.Count != nil || req.BigNum != nil || req.Label != nil {
			t.Fatalf("expected all nil pointers on null, got %+v", req)
		}
	})

	t.Run("bare_zero_values_present", func(t *testing.T) {
		var req flexRequestEnvelope
		if err := json.Unmarshal([]byte(`{"flag":false,"count":0,"bigNum":0,"label":""}`), &req); err != nil {
			t.Fatalf("Unmarshal bare zeros failed: %v", err)
		}
		if req.Flag == nil || req.Flag.Value {
			t.Fatalf("Flag = %+v, want non-nil false", req.Flag)
		}
		if req.Count == nil || req.Count.Value != 0 {
			t.Fatalf("Count = %+v, want non-nil 0", req.Count)
		}
		if req.BigNum == nil || req.BigNum.Value != 0 {
			t.Fatalf("BigNum = %+v, want non-nil 0", req.BigNum)
		}
		if req.Label == nil || req.Label.Value != "" {
			t.Fatalf("Label = %+v, want non-nil empty string", req.Label)
		}
	})

	t.Run("wrapped_zero_values_present", func(t *testing.T) {
		var req flexRequestEnvelope
		body := `{"flag":{"value":false},"count":{"value":0},"bigNum":{"value":0},"label":{"value":""}}`
		if err := json.Unmarshal([]byte(body), &req); err != nil {
			t.Fatalf("Unmarshal wrapped zeros failed: %v", err)
		}
		if req.Flag == nil || req.Flag.Value {
			t.Fatalf("Flag = %+v, want non-nil false", req.Flag)
		}
		if req.Count == nil || req.Count.Value != 0 {
			t.Fatalf("Count = %+v, want non-nil 0", req.Count)
		}
		if req.BigNum == nil || req.BigNum.Value != 0 {
			t.Fatalf("BigNum = %+v, want non-nil 0", req.BigNum)
		}
		if req.Label == nil || req.Label.Value != "" {
			t.Fatalf("Label = %+v, want non-nil empty string", req.Label)
		}
	})

	t.Run("bare_and_wrapped_non_zero_values", func(t *testing.T) {
		const wantI64 int64 = 9223372036854775000
		bodies := []string{
			fmt.Sprintf(`{"flag":true,"count":-42,"bigNum":%d,"label":"cohavora"}`, wantI64),
			fmt.Sprintf(`{"flag":{"value":true},"count":{"value":-42},"bigNum":{"value":%d},"label":{"value":"cohavora"}}`, wantI64),
		}
		for _, body := range bodies {
			var req flexRequestEnvelope
			if err := json.Unmarshal([]byte(body), &req); err != nil {
				t.Fatalf("Unmarshal %s failed: %v", body, err)
			}
			if req.Flag == nil || !req.Flag.Value {
				t.Fatalf("Flag = %+v, want true for %s", req.Flag, body)
			}
			if req.Count == nil || req.Count.Value != -42 {
				t.Fatalf("Count = %+v, want -42 for %s", req.Count, body)
			}
			if req.BigNum == nil || req.BigNum.Value != wantI64 {
				t.Fatalf("BigNum = %+v, want %d for %s", req.BigNum, wantI64, body)
			}
			if req.Label == nil || req.Label.Value != "cohavora" {
				t.Fatalf("Label = %+v, want %q for %s", req.Label, "cohavora", body)
			}
		}
	})

	t.Run("invalid_types_fail_unmarshal", func(t *testing.T) {
		invalidPayloads := []struct {
			name string
			body string
		}{
			{"bool_string", `{"flag":"true"}`},
			{"bool_number", `{"flag":123}`},
			{"bool_array", `{"flag":[]}`},
			{"bool_wrapped_string", `{"flag":{"value":"false"}}`},
			{"int32_string", `{"count":"not-int"}`},
			{"int32_bool", `{"count":true}`},
			{"int32_float", `{"count":1.5}`},
			{"int32_array", `{"count":[]}`},
			{"int32_wrapped_bool", `{"count":{"value":false}}`},
			{"int64_string", `{"bigNum":"not-int"}`},
			{"int64_bool", `{"bigNum":true}`},
			{"int64_float", `{"bigNum":1.5}`},
			{"int64_array", `{"bigNum":[]}`},
			{"int64_wrapped_bool", `{"bigNum":{"value":true}}`},
			{"string_number", `{"label":123}`},
			{"string_bool", `{"label":true}`},
			{"string_array", `{"label":[]}`},
			{"string_wrapped_number", `{"label":{"value":123}}`},
		}
		for _, tc := range invalidPayloads {
			t.Run(tc.name, func(t *testing.T) {
				var req flexRequestEnvelope
				if err := json.Unmarshal([]byte(tc.body), &req); err == nil {
					t.Fatalf("expected error unmarshaling invalid %s (%s), got %+v", tc.name, tc.body, req)
				}
			})
		}
	})
}
