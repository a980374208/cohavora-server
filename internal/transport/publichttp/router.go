// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package publichttp

import (
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/transport/mw"
)

// WSGatewayHandler handles authenticated WebSocket event upgrades on GET /ws/events.
type WSGatewayHandler interface {
	HandleEvents(c *gin.Context)
}

// RouterDeps provides handlers, services, and middleware dependencies for RegisterRoutes.
type RouterDeps struct {
	Auth                   *mw.AuthMiddleware
	AuthService            AuthService
	UserService            UserAccountService
	ContactService         ContactService
	CallService            CallService
	MeetingService         MeetingService
	AgentService           AgentService
	GuildService           GuildService
	DirectMessageService   DirectMessageService
	WebhookService         WebhookService
	WSGateway              WSGatewayHandler
	Redis                  goredis.UniversalClient
	LoginLimiter           *mw.IPRateLimiter
	LoginAccountLimiter    *mw.DualBucketLimiter
	RefreshLimiter         *mw.DualBucketLimiter
	PasswordLimiter        *mw.DualBucketLimiter
	CallStartLimiter       *mw.DualBucketLimiter
	DirectorySearchLimiter *mw.DualBucketLimiter
	ContactRequestLimiter  *mw.DualBucketLimiter
	MeetingCreateLimiter    *mw.DualBucketLimiter
	MeetingJoinLimiter      *mw.DualBucketLimiter
	MeetingTokenLimiter     *mw.DualBucketLimiter
	GuildCreateLimiter      *mw.DualBucketLimiter
	GuildJoinLimiter        *mw.DualBucketLimiter
	ChannelMsgSendLimiter   *mw.DualBucketLimiter
	ChannelMsgSearchLimiter *mw.DualBucketLimiter
	DmSendLimiter           *mw.DualBucketLimiter
	MediaUploadLimiter      *mw.DualBucketLimiter
	I18nDir                 string
	I18nDownloadLimiter    *mw.IPRateLimiter
	LiveKitAPIKey          string
	LiveKitAPISecret       string
	Logger                 *zap.Logger
	ExtraMiddleware        []gin.HandlerFunc
}

func unavailableHTTPAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"errCode": errs.ServerInternalError,
			"errMsg":  "authentication service temporarily unavailable",
		})
	}
}

func unavailableWSAuth() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{
			"code":    "service_unavailable",
			"message": "authentication service temporarily unavailable",
		})
	}
}

// RegisterRoutes mounts CORS, operationID parsing, and all 83 public business HTTP/WS routes on engine.
// Health probes (/healthz, /readyz) are owned by server.Runtime and are intentionally not registered here.
func RegisterRoutes(engine *gin.Engine, deps RouterDeps) {
	if engine == nil {
		return
	}

	engine.Use(mw.PublicCorsHandler())
	engine.Use(limitPublicRequestBody())
	for _, extra := range deps.ExtraMiddleware {
		if extra != nil {
			engine.Use(extra)
		}
	}

	srvSyntheticOpID := mw.EnsureSyntheticOperationID("srv-")
	engine.Use(func(c *gin.Context) {
		if c.Request != nil && c.Request.URL != nil {
			switch c.Request.URL.Path {
			case "/ws/events", "/webhook/livekit":
				srvSyntheticOpID(c)
				return
			}
		}
		c.Next()
	})
	engine.Use(mw.ParseOperationID())

	checkToken := unavailableHTTPAuth()
	checkAccountToken := unavailableHTTPAuth()
	checkTokenWS := unavailableWSAuth()
	if deps.Auth != nil {
		checkToken = deps.Auth.CheckToken()
		checkAccountToken = deps.Auth.CheckAccountToken()
		checkTokenWS = deps.Auth.CheckTokenWS()
	}

	loginLimiter := deps.LoginLimiter
	if loginLimiter == nil {
		loginLimiter = mw.NewRedisIPRateLimiter(deps.Redis, "login", 120, time.Minute)
	}
	loginAccountLimiter := deps.LoginAccountLimiter
	if loginAccountLimiter == nil {
		// IP rate limiting is enforced by loginLimiter on /user/login; keep only the per-account bucket here.
		loginAccountLimiter = mw.NewDualBucketLimiter(deps.Redis, "login_account", 20, 0, time.Minute)
	}
	refreshLimiter := deps.RefreshLimiter
	if refreshLimiter == nil {
		refreshLimiter = mw.NewDualBucketLimiter(deps.Redis, "refresh", 10, 600, time.Minute)
	}
	passwordLimiter := deps.PasswordLimiter
	if passwordLimiter == nil {
		passwordLimiter = mw.NewDualBucketLimiter(deps.Redis, "password_update", 10, 60, time.Minute)
	}
	callStartLimiter := deps.CallStartLimiter
	if callStartLimiter == nil {
		callStartLimiter = mw.NewDualBucketLimiter(deps.Redis, "call_start", 20, 120, time.Minute)
	}
	directorySearchLimiter := deps.DirectorySearchLimiter
	if directorySearchLimiter == nil {
		directorySearchLimiter = mw.NewDualBucketLimiter(deps.Redis, "directory_search", 60, 600, time.Minute)
	}
	contactRequestLimiter := deps.ContactRequestLimiter
	if contactRequestLimiter == nil {
		contactRequestLimiter = mw.NewDualBucketLimiter(deps.Redis, "contact_send_request", 20, 120, time.Minute)
	}
	meetingCreateLimiter := deps.MeetingCreateLimiter
	if meetingCreateLimiter == nil {
		meetingCreateLimiter = mw.NewDualBucketLimiter(deps.Redis, "meeting_create", 20, 120, time.Minute)
	}
	meetingJoinLimiter := deps.MeetingJoinLimiter
	if meetingJoinLimiter == nil {
		meetingJoinLimiter = mw.NewDualBucketLimiter(deps.Redis, "meeting_join", 30, 300, time.Minute)
	}
	meetingTokenLimiter := deps.MeetingTokenLimiter
	if meetingTokenLimiter == nil {
		meetingTokenLimiter = mw.NewDualBucketLimiter(deps.Redis, "meeting_token", 60, 600, time.Minute)
	}
	guildCreateLimiter := deps.GuildCreateLimiter
	if guildCreateLimiter == nil {
		guildCreateLimiter = mw.NewDualBucketLimiter(deps.Redis, "guild_create", 10, 60, time.Minute)
	}
	guildJoinLimiter := deps.GuildJoinLimiter
	if guildJoinLimiter == nil {
		guildJoinLimiter = mw.NewDualBucketLimiter(deps.Redis, "guild_join", 20, 120, time.Minute)
	}
	channelMsgSendLimiter := deps.ChannelMsgSendLimiter
	if channelMsgSendLimiter == nil {
		channelMsgSendLimiter = mw.NewDualBucketLimiter(deps.Redis, "channel_msg_send", 60, 600, time.Minute)
	}
	channelMsgSearchLimiter := deps.ChannelMsgSearchLimiter
	if channelMsgSearchLimiter == nil {
		channelMsgSearchLimiter = mw.NewDualBucketLimiter(deps.Redis, "channel_msg_search", 30, 300, time.Minute)
	}
	dmSendLimiter := deps.DmSendLimiter
	if dmSendLimiter == nil {
		dmSendLimiter = mw.NewDualBucketLimiter(deps.Redis, "dm_send", 60, 600, time.Minute)
	}
	mediaUploadLimiter := deps.MediaUploadLimiter
	if mediaUploadLimiter == nil {
		mediaUploadLimiter = mw.NewDualBucketLimiter(deps.Redis, "media_upload", 15, 90, time.Minute)
	}
	i18nDownloadLimiter := deps.I18nDownloadLimiter
	if i18nDownloadLimiter == nil {
		i18nDownloadLimiter = mw.NewRedisIPRateLimiter(deps.Redis, "i18n_download", 120, time.Minute)
	}

	webhookSvc := deps.WebhookService
	if webhookSvc == nil {
		var callWS, guildWS WebhookService
		if ws, ok := deps.CallService.(WebhookService); ok {
			callWS = ws
		}
		if ws, ok := deps.GuildService.(WebhookService); ok {
			guildWS = ws
		}
		webhookSvc = NewCompositeWebhookService(callWS, guildWS)
	}

	userHandler := NewUserHandler(deps.AuthService, deps.UserService, refreshLimiter).
		WithRateLimiters(loginAccountLimiter, passwordLimiter)
	contactHandler := NewContactHandler(deps.ContactService).
		WithRateLimiters(directorySearchLimiter, contactRequestLimiter)
	callHandler := NewCallHandler(deps.CallService).
		WithStartRateLimiter(callStartLimiter)
	meetingHandler := NewMeetingHandler(deps.MeetingService, deps.AgentService).
		WithRateLimiters(meetingJoinLimiter, meetingTokenLimiter).
		WithCreateRateLimiter(meetingCreateLimiter)
	guildHandler := NewGuildHandler(deps.GuildService).
		WithRateLimiters(guildCreateLimiter, guildJoinLimiter, channelMsgSendLimiter, channelMsgSearchLimiter).
		WithMediaUploadLimiter(mediaUploadLimiter)
	dmHandler := NewDirectMessageHandler(deps.DirectMessageService).
		WithSendRateLimiter(dmSendLimiter)
	webhookHandler := NewLiveKitWebhookHandler(deps.LiveKitAPIKey, deps.LiveKitAPISecret, webhookSvc, deps.Logger)

	// /user group (12 routes)
	userGroup := engine.Group("/user")
	{
		userGroup.POST("/login", loginLimiter.Middleware(), userHandler.Login)
		userGroup.POST("/guest_login", loginLimiter.Middleware(), userHandler.GuestLogin)
		userGroup.POST("/refresh_token", userHandler.RefreshToken)
		userGroup.POST("/sessions", checkAccountToken, userHandler.ListSessions)
		userGroup.POST("/revoke_session", checkAccountToken, userHandler.RevokeSession)
		userGroup.POST("/get_users_info", checkToken, userHandler.GetUsersInfo)
		userGroup.POST("/update_user_password", checkAccountToken, userHandler.UpdateUserPassword)
		userGroup.POST("/logout", checkToken, userHandler.Logout)
		userGroup.POST("/get_profile", checkAccountToken, contactHandler.GetUserProfile)
		userGroup.POST("/update_profile", checkAccountToken, contactHandler.UpdateUserProfile)
		userGroup.POST("/register_push_token", checkAccountToken, callHandler.RegisterPushToken)
		userGroup.POST("/unregister_push_token", checkAccountToken, callHandler.UnregisterPushToken)
	}

	// /directory group (3 routes)
	dirGroup := engine.Group("/directory", checkAccountToken)
	{
		dirGroup.POST("/search", contactHandler.SearchDirectory)
		dirGroup.POST("/get_org_tree", contactHandler.GetOrgTree)
		dirGroup.POST("/get_dept_members", contactHandler.GetDeptMembers)
	}

	// /contact group (7 routes)
	contactGroup := engine.Group("/contact", checkAccountToken)
	{
		contactGroup.POST("/sync_snapshot", contactHandler.SyncContactSnapshot)
		contactGroup.POST("/upsert_relation", contactHandler.UpsertContactRelation)
		contactGroup.POST("/remove_relation", contactHandler.RemoveContactRelation)
		contactGroup.POST("/manage_group", contactHandler.ManageContactGroup)
		contactGroup.POST("/send_request", contactHandler.SendContactRequest)
		contactGroup.POST("/handle_request", contactHandler.HandleContactRequest)
		contactGroup.POST("/list_requests", contactHandler.ListContactRequests)
	}

	// /call group (5 routes)
	callGroup := engine.Group("/call", checkAccountToken)
	{
		callGroup.POST("/start", callHandler.StartCall)
		callGroup.POST("/accept", callHandler.AcceptCall)
		callGroup.POST("/reject", callHandler.RejectCall)
		callGroup.POST("/cancel", callHandler.CancelCall)
		callGroup.POST("/active", callHandler.GetActiveIncomingCall)
	}

	// WebSocket & LiveKit Webhook (2 routes)
	wsHandle := func(c *gin.Context) {
		c.AbortWithStatus(http.StatusServiceUnavailable)
	}
	if deps.WSGateway != nil {
		wsHandle = deps.WSGateway.HandleEvents
	}
	engine.GET("/ws/events", checkTokenWS, wsHandle)
	engine.POST("/webhook/livekit", webhookHandler.HandleWebhook)

	// Static desktop translation bundles (2 public read-only routes)
	i18nHandler := NewI18nHandler(deps.I18nDir)
	i18nGroup := engine.Group("/downloads/i18n")
	if strings.TrimSpace(deps.I18nDir) != "" {
		i18nGroup.Use(i18nDownloadLimiter.Middleware())
	}
	{
		i18nGroup.GET("/manifest.json", i18nHandler.ServeManifest)
		i18nGroup.GET("/:filename", i18nHandler.ServeCatalog)
	}

	// /meeting group (17 routes)
	meetingGroup := engine.Group("/meeting")
	{
		meetingGroup.POST("/book_meeting", checkAccountToken, meetingHandler.BookMeeting)
		meetingGroup.POST("/create_immediate_meeting", checkToken, meetingHandler.CreateImmediateMeeting)
		meetingGroup.POST("/join_meeting", checkToken, meetingHandler.JoinMeeting)
		meetingGroup.POST("/get_meeting_token", checkToken, meetingHandler.GetMeetingToken)
		meetingGroup.POST("/request_agent_token", checkAccountToken, meetingHandler.RequestAgentToken)
		meetingGroup.POST("/get_agent_status", checkToken, meetingHandler.GetAgentStatus)
		meetingGroup.POST("/update_meeting", checkToken, meetingHandler.UpdateMeeting)
		meetingGroup.POST("/get_meeting", checkToken, meetingHandler.GetMeeting)
		meetingGroup.POST("/get_meetings", checkToken, meetingHandler.GetMeetings)
		meetingGroup.POST("/leave_meeting", checkToken, meetingHandler.LeaveMeeting)
		meetingGroup.POST("/end_meeting", checkToken, meetingHandler.EndMeeting)
		meetingGroup.POST("/set_personal_setting", checkToken, meetingHandler.SetPersonalMeetingSettings)
		meetingGroup.POST("/get_personal_setting", checkToken, meetingHandler.GetPersonalMeetingSettings)
		meetingGroup.POST("/operate_meeting_all_stream", checkToken, meetingHandler.OperateMeetingAllStream)
		meetingGroup.POST("/modify_meeting_participant_name", checkToken, meetingHandler.ModifyMeetingParticipantNickName)
		meetingGroup.POST("/remove_participants", checkToken, meetingHandler.RemoveMeetingParticipants)
		meetingGroup.POST("/set_meeting_host_info", checkToken, meetingHandler.SetMeetingHostInfo)
	}

	// /guild group (23 routes)
	guildGroup := engine.Group("/guild", checkAccountToken)
	{
		guildGroup.POST("/list_joined", guildHandler.ListJoinedGuilds)
		guildGroup.POST("/create", guildHandler.CreateGuild)
		guildGroup.POST("/update", guildHandler.UpdateGuild)
		guildGroup.POST("/delete", guildHandler.DeleteGuild)
		guildGroup.POST("/join_by_invite", guildHandler.JoinByInvite)
		guildGroup.POST("/leave", guildHandler.LeaveGuild)
		guildGroup.POST("/kick_member", guildHandler.KickMember)
		guildGroup.POST("/create_invite", guildHandler.CreateInvite)
		guildGroup.POST("/list_members", guildHandler.ListMembers)
		guildGroup.POST("/update_member_roles", guildHandler.UpdateMemberRoles)
		guildGroup.POST("/upsert_role", guildHandler.UpsertRole)
		guildGroup.POST("/delete_role", guildHandler.DeleteRole)
		guildGroup.POST("/list_bans", guildHandler.ListBans)
		guildGroup.POST("/ban_member", guildHandler.BanMember)
		guildGroup.POST("/unban_member", guildHandler.UnbanMember)
		guildGroup.POST("/kick_voice_member", guildHandler.KickVoiceMember)
		guildGroup.POST("/create_channel", guildHandler.CreateChannel)
		guildGroup.POST("/update_channel", guildHandler.UpdateChannel)
		guildGroup.POST("/delete_channel", guildHandler.DeleteChannel)
		guildGroup.POST("/set_pref", guildHandler.SetPref)
		guildGroup.POST("/join_voice", guildHandler.JoinVoice)
		guildGroup.POST("/update_voice_state", guildHandler.UpdateVoiceState)
		guildGroup.POST("/leave_voice", guildHandler.LeaveVoice)
	}

	// /channel_msg group (6 routes)
	channelMsgGroup := engine.Group("/channel_msg", checkAccountToken)
	{
		channelMsgGroup.POST("/history", guildHandler.ChannelMsgHistory)
		channelMsgGroup.POST("/send", guildHandler.ChannelMsgSend)
		channelMsgGroup.POST("/react", guildHandler.ChannelMsgReact)
		channelMsgGroup.POST("/pin", guildHandler.ChannelMsgPin)
		channelMsgGroup.POST("/delete", guildHandler.ChannelMsgDelete)
		channelMsgGroup.POST("/search", guildHandler.ChannelMsgSearch)
	}

	// /dm group (4 routes)
	dmGroup := engine.Group("/dm", checkAccountToken)
	{
		dmGroup.POST("/list_threads", dmHandler.ListThreads)
		dmGroup.POST("/open_thread", dmHandler.OpenThread)
		dmGroup.POST("/history", dmHandler.History)
		dmGroup.POST("/send", dmHandler.Send)
	}

	// /media group (2 routes)
	engine.POST("/media/upload", checkAccountToken, guildHandler.UploadMedia)
	engine.GET("/media/:mediaId", guildHandler.GetMedia)
}
