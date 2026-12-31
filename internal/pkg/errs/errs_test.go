// SPDX-License-Identifier: Apache-2.0

package errs

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestFrozenErrorCodesDistinctAndExpected(t *testing.T) {
	expected := map[string]int{
		"NoError":                           NoError,
		"ServerInternalError":               ServerInternalError,
		"UnknownCode":                       UnknownCode,
		"ArgsError":                         ArgsError,
		"NoPermissionError":                 NoPermissionError,
		"DuplicateKeyError":                 DuplicateKeyError,
		"RecordNotFoundError":               RecordNotFoundError,
		"UserIDNotFoundError":               UserIDNotFoundError,
		"RegisteredAlreadyError":            RegisteredAlreadyError,
		"GroupIDNotFoundError":              GroupIDNotFoundError,
		"GroupIDExisted":                    GroupIDExisted,
		"TokenExpiredError":                 TokenExpiredError,
		"TokenInvalidError":                 TokenInvalidError,
		"TokenMalformedError":               TokenMalformedError,
		"TokenNotValidYetError":             TokenNotValidYetError,
		"TokenUnknownError":                 TokenUnknownError,
		"TokenKickedError":                  TokenKickedError,
		"TokenNotExistError":                TokenNotExistError,
		"HasRegistered":                     HasRegistered,
		"PasswordErr":                       PasswordErr,
		"NotFoundAccountErr":                NotFoundAccountErr,
		"NotFoundUserTokenErr":              NotFoundUserTokenErr,
		"KickOffMeetingError":               KickOffMeetingError,
		"RefreshTokenInvalidError":          RefreshTokenInvalidError,
		"AccountDisabledError":              AccountDisabledError,
		"PasswordChangedError":              PasswordChangedError,
		"SessionRevokedError":               SessionRevokedError,
		"RefreshTokenExpiredError":          RefreshTokenExpiredError,
		"RefreshTokenReuseError":            RefreshTokenReuseError,
		"MeetingUserLimitError":             MeetingUserLimitError,
		"MeetingPasswordError":              MeetingPasswordError,
		"MeetingAuthCheckError":             MeetingAuthCheckError,
		"MeetingCompleteError":              MeetingCompleteError,
		"MeetingAgentAlreadyOnlineError":    MeetingAgentAlreadyOnlineError,
		"MeetingAgentClaimBusyError":        MeetingAgentClaimBusyError,
		"ContactBlockedError":               ContactBlockedError,
		"ContactRequestNotFoundError":       ContactRequestNotFoundError,
		"ContactRequestAlreadyHandledError": ContactRequestAlreadyHandledError,
		"ContactNotFoundError":              ContactNotFoundError,
		"DepartmentNotFoundError":           DepartmentNotFoundError,
		"CallBusyError":                     CallBusyError,
		"CallNotFoundError":                 CallNotFoundError,
		"CallAlreadyEndedError":             CallAlreadyEndedError,
		"CallPermissionDeniedError":         CallPermissionDeniedError,
		"GuildNotFoundError":                GuildNotFoundError,
		"GuildInviteInvalidError":           GuildInviteInvalidError,
		"GuildPermissionDeniedError":        GuildPermissionDeniedError,
		"ChannelNotFoundError":              ChannelNotFoundError,
		"VoiceChannelFullError":             VoiceChannelFullError,
		"DmBlockedByPrivacyError":           DmBlockedByPrivacyError,
		"GuildOwnerCannotLeaveError":        GuildOwnerCannotLeaveError,
		"ChannelPasswordError":              ChannelPasswordError,
		"DatabaseError":                     DatabaseError,
		"NetworkError":                      NetworkError,
		"DataError":                         DataError,
	}

	seen := make(map[int]string, len(expected))
	for name, code := range expected {
		if prev, dup := seen[code]; dup {
			t.Fatalf("duplicate code %d between %s and %s", code, prev, name)
		}
		seen[code] = name
	}

	if NoError != 0 || ServerInternalError != 500 || UnknownCode != 1000 || DataError != 900007 {
		t.Fatal("core constant values mismatched")
	}
	if TokenExpiredError != 1501 || TokenNotExistError != 1507 {
		t.Fatal("token error range mismatched")
	}
}

func TestWrapUnwrapIsAndExtractCode(t *testing.T) {
	if Wrap(nil) != nil || WrapMsg(nil, "ignored") != nil {
		t.Fatal("wrapping nil must return nil")
	}
	if ExtractCode(nil) != NoError || !IsCode(nil, NoError) {
		t.Fatal("nil error must report NoError")
	}

	plain := errors.New("socket closed")
	wrappedPlain := WrapMsg(plain, "dial failed", "addr", "127.0.0.1:16379", "dangling")
	if !strings.Contains(wrappedPlain.Error(), "addr=127.0.0.1:16379") || !strings.Contains(wrappedPlain.Error(), "dangling") {
		t.Fatalf("unexpected wrapped error string: %q", wrappedPlain.Error())
	}
	if Unwrap(wrappedPlain) != plain {
		t.Fatalf("expected Unwrap on non-CodeError chain to return root error, got %v", Unwrap(wrappedPlain))
	}
	if ExtractCode(wrappedPlain) != UnknownCode || !IsCode(wrappedPlain, UnknownCode) {
		t.Fatalf("expected UnknownCode for plain error, got %d", ExtractCode(wrappedPlain))
	}

	coded := ErrMeetingAuthCheck.WrapMsg("host check failed", "meetingID", "m-1")
	outer := fmt.Errorf("rpc call: %w", WrapMsg(coded, "layer2"))

	if !ErrMeetingAuthCheck.Is(outer) {
		t.Fatal("expected sentinel.Is(outer) to match")
	}
	if !errors.Is(outer, ErrMeetingAuthCheck) {
		t.Fatal("expected errors.Is(outer, sentinel) to match")
	}
	if ErrArgs.Is(outer) || IsCode(outer, ArgsError) {
		t.Fatal("unrelated error sentinel must not match")
	}
	if ExtractCode(outer) != MeetingAuthCheckError || !IsCode(outer, MeetingAuthCheckError) {
		t.Fatalf("expected code %d, got %d", MeetingAuthCheckError, ExtractCode(outer))
	}

	ce, ok := Unwrap(outer).(CodeError)
	if !ok || ce.Code() != MeetingAuthCheckError {
		t.Fatalf("expected Unwrap(outer) to expose CodeError, got %T (%v)", Unwrap(outer), Unwrap(outer))
	}
	if !strings.Contains(ce.Detail(), "host check failed") || !strings.Contains(ce.Detail(), "meetingID=m-1") {
		t.Fatalf("unexpected detail: %q", ce.Detail())
	}

	detailed := ErrArgs.WithDetail("missing title")
	if detailed.Detail() != "missing title" || ErrArgs.Detail() != "" {
		t.Fatal("WithDetail must return an immutable copy")
	}
	if ce0 := NewCodeError(0, "zero"); ExtractCode(ce0) != UnknownCode {
		t.Fatalf("expected code 0 CodeError to extract as UnknownCode, got %d", ExtractCode(ce0))
	}
}

func TestAllSentinelsHaveExpectedCodes(t *testing.T) {
	cases := []struct {
		err  CodeError
		code int
	}{
		{ErrArgs, ArgsError},
		{ErrInternalServer, ServerInternalError},
		{ErrNoPermission, NoPermissionError},
		{ErrDuplicateKey, DuplicateKeyError},
		{ErrRecordNotFound, RecordNotFoundError},
		{ErrTokenExpired, TokenExpiredError},
		{ErrTokenInvalid, TokenInvalidError},
		{ErrTokenMalformed, TokenMalformedError},
		{ErrTokenNotValidYet, TokenNotValidYetError},
		{ErrTokenUnknown, TokenUnknownError},
		{ErrTokenKicked, TokenKickedError},
		{ErrTokenNotExist, TokenNotExistError},
		{ErrDatabase, DatabaseError},
		{ErrNetwork, NetworkError},
		{ErrUserIDNotFound, UserIDNotFoundError},
		{ErrRegisteredAlready, HasRegistered},
		{ErrUserPasswordError, PasswordErr},
		{ErrUserAccountNotFoundErr, NotFoundAccountErr},
		{ErrUserTokenNotFoundErr, NotFoundUserTokenErr},
		{ErrKickOffMeeting, KickOffMeetingError},
		{ErrRefreshTokenInvalid, RefreshTokenInvalidError},
		{ErrAccountDisabled, AccountDisabledError},
		{ErrPasswordChanged, PasswordChangedError},
		{ErrSessionRevoked, SessionRevokedError},
		{ErrRefreshTokenExpired, RefreshTokenExpiredError},
		{ErrRefreshTokenReuse, RefreshTokenReuseError},
		{ErrMeetingUserLimit, MeetingUserLimitError},
		{ErrMeetingPasswordNotMatch, MeetingPasswordError},
		{ErrMeetingAuthCheck, MeetingAuthCheckError},
		{ErrMeetingAlreadyCompleted, MeetingCompleteError},
		{ErrMeetingAgentAlreadyOnline, MeetingAgentAlreadyOnlineError},
		{ErrMeetingAgentClaimBusy, MeetingAgentClaimBusyError},
		{ErrContactBlocked, ContactBlockedError},
		{ErrContactRequestNotFound, ContactRequestNotFoundError},
		{ErrContactRequestAlreadyHandled, ContactRequestAlreadyHandledError},
		{ErrContactNotFound, ContactNotFoundError},
		{ErrDepartmentNotFound, DepartmentNotFoundError},
		{ErrCallBusy, CallBusyError},
		{ErrCallNotFound, CallNotFoundError},
		{ErrCallAlreadyEnded, CallAlreadyEndedError},
		{ErrCallPermissionDenied, CallPermissionDeniedError},
		{ErrGuildNotFound, GuildNotFoundError},
		{ErrGuildInviteInvalid, GuildInviteInvalidError},
		{ErrGuildPermissionDenied, GuildPermissionDeniedError},
		{ErrChannelNotFound, ChannelNotFoundError},
		{ErrVoiceChannelFull, VoiceChannelFullError},
		{ErrDmBlockedByPrivacy, DmBlockedByPrivacyError},
		{ErrGuildOwnerCannotLeave, GuildOwnerCannotLeaveError},
	}
	for _, tc := range cases {
		if tc.err.Code() != tc.code {
			t.Fatalf("sentinel %v has code %d, want %d", tc.err, tc.err.Code(), tc.code)
		}
	}
}
