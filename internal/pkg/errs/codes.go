// SPDX-License-Identifier: Apache-2.0

package errs

// Wire-compatible integer error codes shared across HTTP, WebSocket, and internal services.
const (
	NoError             = 0
	ServerInternalError = 500

	UnknownCode         = 1000
	ArgsError           = 1001
	NoPermissionError   = 1002
	DuplicateKeyError   = 1003
	RecordNotFoundError = 1004

	UserIDNotFoundError    = 1101
	RegisteredAlreadyError = 1102

	GroupIDNotFoundError = 1201
	GroupIDExisted       = 1202

	TokenExpiredError     = 1501
	TokenInvalidError     = 1502
	TokenMalformedError   = 1503
	TokenNotValidYetError = 1504
	TokenUnknownError     = 1505
	TokenKickedError      = 1506
	TokenNotExistError    = 1507

	HasRegistered            = 100001
	PasswordErr              = 100002
	NotFoundAccountErr       = 100003
	NotFoundUserTokenErr     = 100004
	KickOffMeetingError      = 100010
	RefreshTokenInvalidError = 100011
	AccountDisabledError     = 100012
	PasswordChangedError     = 100013
	SessionRevokedError      = 100014
	RefreshTokenExpiredError = 100015
	RefreshTokenReuseError   = 100016

	MeetingUserLimitError          = 200001
	MeetingPasswordError           = 200002
	MeetingAuthCheckError          = 200003
	MeetingCompleteError           = 200004
	MeetingAgentAlreadyOnlineError = 200005
	MeetingAgentClaimBusyError     = 200006

	ContactBlockedError               = 300001
	ContactRequestNotFoundError       = 300002
	ContactRequestAlreadyHandledError = 300003
	ContactNotFoundError              = 300004
	DepartmentNotFoundError           = 300005

	CallBusyError             = 310001
	CallNotFoundError         = 310002
	CallAlreadyEndedError     = 310003
	CallPermissionDeniedError = 310004

	GuildNotFoundError         = 320001
	GuildInviteInvalidError    = 320002
	GuildPermissionDeniedError = 320003
	ChannelNotFoundError       = 320004
	VoiceChannelFullError      = 320005
	DmBlockedByPrivacyError    = 320006
	GuildOwnerCannotLeaveError = 320007
	ChannelPasswordError       = 320008

	DatabaseError = 900002
	NetworkError  = 900004
	DataError     = 900007
)

// Predefined sentinel CodeErrors for common framework, auth, meeting, contact, and call errors.
var (
	ErrArgs           = NewCodeError(ArgsError, "ArgsError")
	ErrInternalServer = NewCodeError(ServerInternalError, "ServerInternalError")
	ErrNoPermission   = NewCodeError(NoPermissionError, "NoPermissionError")
	ErrDuplicateKey   = NewCodeError(DuplicateKeyError, "DuplicateKeyError")
	ErrRecordNotFound = NewCodeError(RecordNotFoundError, "RecordNotFoundError")

	ErrTokenExpired     = NewCodeError(TokenExpiredError, "TokenExpiredError")
	ErrTokenInvalid     = NewCodeError(TokenInvalidError, "TokenInvalidError")
	ErrTokenMalformed   = NewCodeError(TokenMalformedError, "TokenMalformedError")
	ErrTokenNotValidYet = NewCodeError(TokenNotValidYetError, "TokenNotValidYetError")
	ErrTokenUnknown     = NewCodeError(TokenUnknownError, "TokenUnknownError")
	ErrTokenKicked      = NewCodeError(TokenKickedError, "TokenKickedError")
	ErrTokenNotExist    = NewCodeError(TokenNotExistError, "TokenNotExistError")

	ErrDatabase = NewCodeError(DatabaseError, "DatabaseError")
	ErrNetwork  = NewCodeError(NetworkError, "NetworkError")

	ErrUserIDNotFound         = NewCodeError(UserIDNotFoundError, "UserIDNotFoundError")
	ErrRegisteredAlready      = NewCodeError(HasRegistered, "RegisteredAlreadyError")
	ErrUserPasswordError      = NewCodeError(PasswordErr, "PasswordErr")
	ErrUserAccountNotFoundErr = NewCodeError(NotFoundAccountErr, "NotFoundAccountErr")
	ErrUserTokenNotFoundErr   = NewCodeError(NotFoundUserTokenErr, "NotFoundUserTokenErr")
	ErrKickOffMeeting         = NewCodeError(KickOffMeetingError, "KickOffMeetingError")
	ErrRefreshTokenInvalid    = NewCodeError(RefreshTokenInvalidError, "RefreshTokenInvalidError")
	ErrAccountDisabled        = NewCodeError(AccountDisabledError, "AccountDisabledError")
	ErrPasswordChanged        = NewCodeError(PasswordChangedError, "PasswordChangedError")
	ErrSessionRevoked         = NewCodeError(SessionRevokedError, "SessionRevokedError")
	ErrRefreshTokenExpired    = NewCodeError(RefreshTokenExpiredError, "RefreshTokenExpiredError")
	ErrRefreshTokenReuse      = NewCodeError(RefreshTokenReuseError, "RefreshTokenReuseError")

	ErrMeetingUserLimit          = NewCodeError(MeetingUserLimitError, "MeetingUserLimitError")
	ErrMeetingPasswordNotMatch   = NewCodeError(MeetingPasswordError, "MeetingPasswordError")
	ErrMeetingAuthCheck          = NewCodeError(MeetingAuthCheckError, "MeetingAuthCheckError")
	ErrMeetingAlreadyCompleted   = NewCodeError(MeetingCompleteError, "MeetingCompleteError")
	ErrMeetingAgentAlreadyOnline = NewCodeError(MeetingAgentAlreadyOnlineError, "MeetingAgentAlreadyOnlineError")
	ErrMeetingAgentClaimBusy     = NewCodeError(MeetingAgentClaimBusyError, "MeetingAgentClaimBusyError")

	ErrContactBlocked               = NewCodeError(ContactBlockedError, "ContactBlockedError")
	ErrContactRequestNotFound       = NewCodeError(ContactRequestNotFoundError, "ContactRequestNotFoundError")
	ErrContactRequestAlreadyHandled = NewCodeError(ContactRequestAlreadyHandledError, "ContactRequestAlreadyHandledError")
	ErrContactNotFound              = NewCodeError(ContactNotFoundError, "ContactNotFoundError")
	ErrDepartmentNotFound           = NewCodeError(DepartmentNotFoundError, "DepartmentNotFoundError")

	ErrCallBusy             = NewCodeError(CallBusyError, "CallBusyError")
	ErrCallNotFound         = NewCodeError(CallNotFoundError, "CallNotFoundError")
	ErrCallAlreadyEnded     = NewCodeError(CallAlreadyEndedError, "CallAlreadyEndedError")
	ErrCallPermissionDenied = NewCodeError(CallPermissionDeniedError, "CallPermissionDeniedError")

	ErrGuildNotFound         = NewCodeError(GuildNotFoundError, "GuildNotFoundError")
	ErrGuildInviteInvalid    = NewCodeError(GuildInviteInvalidError, "GuildInviteInvalidError")
	ErrGuildPermissionDenied = NewCodeError(GuildPermissionDeniedError, "GuildPermissionDeniedError")
	ErrChannelNotFound       = NewCodeError(ChannelNotFoundError, "ChannelNotFoundError")
	ErrVoiceChannelFull      = NewCodeError(VoiceChannelFullError, "VoiceChannelFullError")
	ErrDmBlockedByPrivacy      = NewCodeError(DmBlockedByPrivacyError, "DmBlockedByPrivacyError")
	ErrGuildOwnerCannotLeave   = NewCodeError(GuildOwnerCannotLeaveError, "GuildOwnerCannotLeaveError")
	ErrChannelPasswordNotMatch = NewCodeError(ChannelPasswordError, "ChannelPasswordError")
)
