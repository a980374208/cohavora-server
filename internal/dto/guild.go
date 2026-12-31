// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// GuildRoleDto describes a guild permission role.
type GuildRoleDto struct {
	RoleID      string `json:"roleId"`
	GuildID     string `json:"guildId"`
	Key         string `json:"key"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	ColorHex    string `json:"colorHex"`
	Permissions int64  `json:"permissions"`
	Position    int32  `json:"position"`
	Hoist       bool   `json:"hoist,omitempty"`
	Mentionable bool   `json:"mentionable,omitempty"`
	IsSystem    bool   `json:"isSystem"`
}

// ChannelPermOverwriteDto describes an allow/deny permission override on a channel or category.
type ChannelPermOverwriteDto struct {
	TargetType string `json:"targetType"`
	TargetID   string `json:"targetId"`
	Allow      int64  `json:"allow"`
	Deny       int64  `json:"deny"`
}

// GuildChannelDto describes a category, text channel, or voice channel projected for the caller.
type GuildChannelDto struct {
	ChannelID        string                    `json:"channelId"`
	GuildID          string                    `json:"guildId"`
	ParentID         string                    `json:"parentId"`
	Kind             string                    `json:"kind"`
	Name             string                    `json:"name"`
	Topic            string                    `json:"topic"`
	Position         int32                     `json:"position"`
	UserLimit        int32                     `json:"userLimit"`
	BitrateKbps      int32                     `json:"bitrateKbps"`
	DefaultCollapsed    bool                      `json:"defaultCollapsed"`
	ExposeVoicePresence bool                      `json:"exposeVoicePresence"`
	Locked              bool                      `json:"locked"`
	Overwrites       []ChannelPermOverwriteDto `json:"overwrites"`
	LastMsgSeq       int64                     `json:"lastMsgSeq"`
	LastMsgPreview   string                    `json:"lastMsgPreview"`
	LastMsgAtMs      int64                     `json:"lastMsgAtMs"`
	UnreadCount      int64                     `json:"unreadCount"`
	MuteUntilMs      int64                     `json:"muteUntilMs"`
	Followed         bool                      `json:"followed"`
	Collapsed        bool                      `json:"collapsed"`
	LastReadSeq      int64                     `json:"lastReadSeq"`
}

// VoiceMemberStateDto describes a participant's live voice channel presence state.
type VoiceMemberStateDto struct {
	GuildID       string `json:"guildId"`
	ChannelID     string `json:"channelId"`
	UserID        string `json:"userId"`
	Nickname      string `json:"nickname"`
	AvatarColor   string `json:"avatarColor"`
	RoleBadge     string `json:"roleBadge"`
	SelfMuted     bool   `json:"selfMuted"`
	SelfDeafened  bool   `json:"selfDeafened"`
	ServerMuted   bool   `json:"serverMuted"`
	ScreenSharing bool   `json:"screenSharing"`
	ShareTitle    string `json:"shareTitle"`
	CameraOn      bool   `json:"cameraOn"`
	JoinedAtMs    int64  `json:"joinedAtMs"`
}

// GuildSnapshot describes a full guild state snapshot projected for a specific member.
type GuildSnapshot struct {
	GuildID             string                `json:"guildId"`
	Name                string                `json:"name"`
	IconText            string                `json:"iconText"`
	IconColor           string                `json:"iconColor"`
	IconURL             string                `json:"iconUrl,omitempty"`
	Description         string                `json:"description"`
	OwnerUserID         string                `json:"ownerUserId"`
	TemplateKey         string                `json:"templateKey"`
	RegionTag           string                `json:"regionTag"`
	InviteCode          string                `json:"inviteCode"`
	InviteOnly          bool                  `json:"inviteOnly"`
	MyNickname          string                `json:"myNickname"`
	MuteUntilMs         int64                 `json:"muteUntilMs"`
	AllowDirectMessages bool                  `json:"allowDirectMessages"`
	SuppressEveryone    bool                  `json:"suppressEveryone"`
	UnreadCount         int64                 `json:"unreadCount"`
	Roles               []GuildRoleDto        `json:"roles"`
	MyRoleIDs           []string              `json:"myRoleIds"`
	MyPermissions       int64                 `json:"myPermissions"`
	Channels            []GuildChannelDto     `json:"channels"`
	VoiceStates         []VoiceMemberStateDto `json:"voiceStates"`
}

// GuildMemberDto describes a guild member enriched with online presence and live voice state.
type GuildMemberDto struct {
	GuildID           string   `json:"guildId"`
	UserID            string   `json:"userId"`
	Nickname          string   `json:"nickname"`
	Signature         string   `json:"signature"`
	AvatarURL         string   `json:"avatarUrl,omitempty"`
	AvatarColor       string   `json:"avatarColor"`
	RoleIDs           []string `json:"roleIds"`
	RoleBadge         string   `json:"roleBadge"`
	RoleColor         string   `json:"roleColor"`
	IsOwner           bool     `json:"isOwner"`
	Online            bool     `json:"online"`
	PresenceStatus    string   `json:"presenceStatus"`
	ActiveChannelID   string   `json:"activeChannelId"`
	ActiveChannelName string   `json:"activeChannelName"`
	ScreenSharing     bool     `json:"screenSharing"`
	SelfMuted         bool     `json:"selfMuted"`
	SelfDeafened      bool     `json:"selfDeafened"`
	JoinedAtMs        int64    `json:"joinedAtMs"`
}

// MessageReactionDto describes an emoji reaction summary on a channel or DM message.
type MessageReactionDto struct {
	Emoji   string   `json:"emoji"`
	Count   int      `json:"count"`
	UserIDs []string `json:"userIds"`
	Me      bool     `json:"me"`
}

// ChannelMessageDto describes a channel chat message (for both text channels and voice-room side chat).
type ChannelMessageDto struct {
	MessageID         string               `json:"messageId"`
	GuildID           string               `json:"guildId"`
	ChannelID         string               `json:"channelId"`
	Seq               int64                `json:"seq"`
	SenderUserID      string               `json:"senderUserId"`
	SenderNickname    string               `json:"senderNickname"`
	SenderAvatarURL   string               `json:"senderAvatarUrl,omitempty"`
	SenderRoleColor   string               `json:"senderRoleColor"`
	Kind              string               `json:"kind"`
	Content           string               `json:"content"`
	ImageURL          string               `json:"imageUrl,omitempty"`
	ImageWidth        int                  `json:"imageWidth,omitempty"`
	ImageHeight       int                  `json:"imageHeight,omitempty"`
	InviteChannelID   string               `json:"inviteChannelId"`
	InviteChannelName string               `json:"inviteChannelName"`
	ReplyToId         string               `json:"replyToId"`
	ReplySenderName   string               `json:"replySenderName"`
	ReplyPreview      string               `json:"replyPreview"`
	Mentions          []string             `json:"mentions"`
	Reactions         []MessageReactionDto `json:"reactions"`
	Pinned            bool                 `json:"pinned"`
	CreatedAtMs       int64                `json:"createdAtMs"`
	Deleted           bool                 `json:"deleted"`
}

// VoiceStateUpdatedEvent is the WebSocket payload broadcast on `guild.voice_state_updated`.
type VoiceStateUpdatedEvent struct {
	VoiceMemberStateDto
	Left       bool                 `json:"left"`
	VoiceState *VoiceMemberStateDto `json:"voiceState,omitempty"`
}

// ChannelMessageEvent is the WebSocket payload broadcast on `channel.message_created` and `channel.message_updated`.
type ChannelMessageEvent struct {
	ChannelMessageDto
	Message ChannelMessageDto `json:"message"`
}

// ChannelMessageDeletedEvent is the WebSocket payload broadcast on `channel.message_deleted`.
type ChannelMessageDeletedEvent struct {
	GuildID   string `json:"guildId"`
	ChannelID string `json:"channelId"`
	MessageID string `json:"messageId"`
}

// ListJoinedGuildsReq represents POST /guild/list_joined input.
type ListJoinedGuildsReq struct {
	OperatorUserID string `json:"-"`
}

// ListJoinedGuildsResp represents POST /guild/list_joined output.
type ListJoinedGuildsResp struct {
	Guilds []GuildSnapshot `json:"guilds"`
}

// CreateGuildReq represents POST /guild/create input.
type CreateGuildReq struct {
	OperatorUserID string `json:"-"`
	Name           string `json:"name"`
	IconText       string `json:"iconText"`
	IconColor      string `json:"iconColor"`
	IconURL        string `json:"iconUrl,omitempty"`
	TemplateKey    string `json:"templateKey"`
	RegionTag      string `json:"regionTag"`
	InviteOnly     bool   `json:"inviteOnly,omitempty"`
}

// CreateGuildResp represents POST /guild/create output.
type CreateGuildResp struct {
	Guild GuildSnapshot `json:"guild"`
}

// JoinGuildByInviteReq represents POST /guild/join_by_invite input.
type JoinGuildByInviteReq struct {
	OperatorUserID string `json:"-"`
	CodeOrGuildID  string `json:"codeOrGuildId"`
}

// JoinGuildByInviteResp represents POST /guild/join_by_invite output.
type JoinGuildByInviteResp struct {
	Guild GuildSnapshot `json:"guild"`
}

// LeaveGuildReq represents POST /guild/leave input.
type LeaveGuildReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
}

// LeaveGuildResp represents POST /guild/leave output.
type LeaveGuildResp struct {
	GuildID string `json:"guildId"`
}

// UpdateGuildReq represents POST /guild/update input.
type UpdateGuildReq struct {
	OperatorUserID string  `json:"-"`
	GuildID        string  `json:"guildId"`
	Name           *string `json:"name"`
	IconText       *string `json:"iconText"`
	IconColor      *string `json:"iconColor"`
	IconURL        *string `json:"iconUrl"`
	Description    *string `json:"description"`
	RegionTag      *string `json:"regionTag"`
	InviteOnly     *bool   `json:"inviteOnly,omitempty"`
}

// UpdateGuildResp represents POST /guild/update output.
type UpdateGuildResp struct {
	Guild GuildSnapshot `json:"guild"`
}

// DeleteGuildReq represents POST /guild/delete input.
type DeleteGuildReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
}

// DeleteGuildResp represents POST /guild/delete output.
type DeleteGuildResp struct {
	GuildID string `json:"guildId"`
}

// KickGuildMemberReq represents POST /guild/kick_member input.
type KickGuildMemberReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	TargetUserID   string `json:"targetUserId"`
}

// KickGuildMemberResp represents POST /guild/kick_member output.
type KickGuildMemberResp struct {
	GuildID      string `json:"guildId"`
	TargetUserID string `json:"targetUserId"`
}

// CreateGuildInviteReq represents POST /guild/create_invite input.
type CreateGuildInviteReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
}

// CreateGuildInviteResp represents POST /guild/create_invite output.
type CreateGuildInviteResp struct {
	GuildID    string `json:"guildId"`
	ChannelID  string `json:"channelId"`
	InviteCode string `json:"inviteCode"`
}

// ListGuildMembersReq represents POST /guild/list_members input.
type ListGuildMembersReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
}

// ListGuildMembersResp represents POST /guild/list_members output.
type ListGuildMembersResp struct {
	GuildID string           `json:"guildId"`
	Members []GuildMemberDto `json:"members"`
}

// UpdateGuildMemberRolesReq represents POST /guild/update_member_roles input.
type UpdateGuildMemberRolesReq struct {
	OperatorUserID string   `json:"-"`
	GuildID        string   `json:"guildId"`
	TargetUserID   string   `json:"targetUserId"`
	RoleIDs        []string `json:"roleIds"`
}

// UpdateGuildMemberRolesResp represents POST /guild/update_member_roles output.
type UpdateGuildMemberRolesResp struct {
	GuildID      string   `json:"guildId"`
	TargetUserID string   `json:"targetUserId"`
	RoleIDs      []string `json:"roleIds"`
}

// UpsertGuildRoleReq represents POST /guild/upsert_role input.
type UpsertGuildRoleReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	RoleID         string `json:"roleId"`
	Name           string `json:"name"`
	Description    string `json:"description"`
	ColorHex       string `json:"colorHex"`
	Permissions    int64  `json:"permissions"`
	Hoist          bool   `json:"hoist"`
	Mentionable    bool   `json:"mentionable"`
}

// UpsertGuildRoleResp represents POST /guild/upsert_role output.
type UpsertGuildRoleResp struct {
	Role  GuildRoleDto   `json:"role"`
	Roles []GuildRoleDto `json:"roles"`
}

// DeleteGuildRoleReq represents POST /guild/delete_role input.
type DeleteGuildRoleReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	RoleID         string `json:"roleId"`
}

// DeleteGuildRoleResp represents POST /guild/delete_role output.
type DeleteGuildRoleResp struct {
	GuildID string         `json:"guildId"`
	RoleID  string         `json:"roleId"`
	Roles   []GuildRoleDto `json:"roles"`
}

// GuildBanDto describes a banned user entry in a guild's blacklist.
type GuildBanDto struct {
	GuildID          string `json:"guildId"`
	UserID           string `json:"userId"`
	Account          string `json:"account"`
	Nickname         string `json:"nickname"`
	AvatarURL        string `json:"avatarUrl,omitempty"`
	OperatorUserID   string `json:"operatorUserId"`
	OperatorNickname string `json:"operatorNickname"`
	Reason           string `json:"reason"`
	CreatedAtMs      int64  `json:"createdAtMs"`
}

// ListGuildBansReq represents POST /guild/list_bans input.
type ListGuildBansReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	Keyword        string `json:"keyword"`
}

// ListGuildBansResp represents POST /guild/list_bans output.
type ListGuildBansResp struct {
	GuildID string        `json:"guildId"`
	Total   int           `json:"total"`
	Bans    []GuildBanDto `json:"bans"`
}

// BanGuildMemberReq represents POST /guild/ban_member input.
type BanGuildMemberReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	TargetUserID   string `json:"targetUserId"`
	Reason         string `json:"reason"`
}

// BanGuildMemberResp represents POST /guild/ban_member output.
type BanGuildMemberResp struct {
	Ban GuildBanDto `json:"ban"`
}

// UnbanGuildMemberReq represents POST /guild/unban_member input.
type UnbanGuildMemberReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	TargetUserID   string `json:"targetUserId"`
}

// UnbanGuildMemberResp represents POST /guild/unban_member output.
type UnbanGuildMemberResp struct {
	GuildID      string `json:"guildId"`
	TargetUserID string `json:"targetUserId"`
}

// KickVoiceMemberReq represents POST /guild/kick_voice_member input.
type KickVoiceMemberReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	TargetUserID   string `json:"targetUserId"`
}

// KickVoiceMemberResp represents POST /guild/kick_voice_member output.
type KickVoiceMemberResp struct {
	GuildID      string `json:"guildId"`
	ChannelID    string `json:"channelId"`
	TargetUserID string `json:"targetUserId"`
}

// CreateChannelReq represents POST /guild/create_channel input.
type CreateChannelReq struct {
	OperatorUserID   string                    `json:"-"`
	GuildID          string                    `json:"guildId"`
	ParentID         string                    `json:"parentId"`
	Kind             string                    `json:"kind"`
	Name             string                    `json:"name"`
	Topic            string                    `json:"topic"`
	UserLimit        int32                     `json:"userLimit"`
	BitrateKbps      int32                     `json:"bitrateKbps"`
	DefaultCollapsed    bool                      `json:"defaultCollapsed"`
	ExposeVoicePresence bool                      `json:"exposeVoicePresence,omitempty"`
	Password            string                    `json:"password"`
	Overwrites       []ChannelPermOverwriteDto `json:"overwrites"`
}

// CreateChannelResp represents POST /guild/create_channel output.
type CreateChannelResp struct {
	Channel GuildChannelDto `json:"channel"`
}

// UpdateChannelReq represents POST /guild/update_channel input.
type UpdateChannelReq struct {
	OperatorUserID   string                     `json:"-"`
	GuildID          string                     `json:"guildId"`
	ChannelID        string                     `json:"channelId"`
	ParentID         *string                    `json:"parentId"`
	Name             *string                    `json:"name"`
	Topic            *string                    `json:"topic"`
	UserLimit        *int32                     `json:"userLimit"`
	BitrateKbps      *int32                     `json:"bitrateKbps"`
	Position         *int32                     `json:"position"`
	DefaultCollapsed    *bool                      `json:"defaultCollapsed"`
	ExposeVoicePresence *bool                      `json:"exposeVoicePresence,omitempty"`
	Password            *string                    `json:"password"`
	Overwrites       *[]ChannelPermOverwriteDto `json:"overwrites"`
}

// UpdateChannelResp represents POST /guild/update_channel output.
type UpdateChannelResp struct {
	Channel GuildChannelDto `json:"channel"`
}

// DeleteChannelReq represents POST /guild/delete_channel input.
type DeleteChannelReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
}

// DeleteChannelResp represents POST /guild/delete_channel output.
type DeleteChannelResp struct {
	GuildID   string `json:"guildId"`
	ChannelID string `json:"channelId"`
}

// SetGuildPrefReq represents POST /guild/set_pref input.
type SetGuildPrefReq struct {
	OperatorUserID      string  `json:"-"`
	GuildID             string  `json:"guildId"`
	ChannelID           string  `json:"channelId"`
	MuteDurationMinutes *int64  `json:"muteDurationMinutes"`
	Followed            *bool   `json:"followed"`
	Collapsed           *bool   `json:"collapsed"`
	MarkReadSeq         *int64  `json:"markReadSeq"`
	AllowDirectMessages *bool   `json:"allowDirectMessages"`
	SuppressEveryone    *bool   `json:"suppressEveryone"`
	Nickname            *string `json:"nickname"`
}

// SetGuildPrefResp represents POST /guild/set_pref output.
type SetGuildPrefResp struct {
	GuildID             string `json:"guildId"`
	ChannelID           string `json:"channelId"`
	MuteUntilMs         int64  `json:"muteUntilMs"`
	Followed            bool   `json:"followed"`
	Collapsed           bool   `json:"collapsed"`
	LastReadSeq         int64  `json:"lastReadSeq"`
	AllowDirectMessages bool   `json:"allowDirectMessages"`
	SuppressEveryone    bool   `json:"suppressEveryone"`
	Nickname            string `json:"nickname"`
}

// JoinVoiceReq represents POST /guild/join_voice input.
type JoinVoiceReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	SelfMuted      bool   `json:"selfMuted"`
	SelfDeafened   bool   `json:"selfDeafened"`
	Password       string `json:"password"`
}

// JoinVoiceResp represents POST /guild/join_voice output.
type JoinVoiceResp struct {
	GuildID     string                `json:"guildId"`
	ChannelID   string                `json:"channelId"`
	RoomName    string                `json:"roomName"`
	LiveKitURL  string                `json:"livekitUrl"`
	Token       string                `json:"token"`
	VoiceStates []VoiceMemberStateDto `json:"voiceStates"`
}

// UpdateVoiceStateReq represents POST /guild/update_voice_state input.
type UpdateVoiceStateReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	SelfMuted      bool   `json:"selfMuted"`
	SelfDeafened   bool   `json:"selfDeafened"`
	ScreenSharing  bool   `json:"screenSharing"`
	ShareTitle     string `json:"shareTitle"`
	CameraOn       bool   `json:"cameraOn"`
}

// UpdateVoiceStateResp represents POST /guild/update_voice_state output.
type UpdateVoiceStateResp struct {
	VoiceState VoiceMemberStateDto `json:"voiceState"`
}

// LeaveVoiceReq represents POST /guild/leave_voice input.
type LeaveVoiceReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
}

// LeaveVoiceResp represents POST /guild/leave_voice output.
type LeaveVoiceResp struct {
	GuildID   string `json:"guildId"`
	ChannelID string `json:"channelId"`
}

// ChannelMsgHistoryReq represents POST /channel_msg/history input.
type ChannelMsgHistoryReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	BeforeSeq      int64  `json:"beforeSeq"`
	Limit          int64  `json:"limit"`
	PinnedOnly     bool   `json:"pinnedOnly"`
	Password       string `json:"password"`
}

// ChannelMsgHistoryResp represents POST /channel_msg/history output.
type ChannelMsgHistoryResp struct {
	GuildID   string              `json:"guildId"`
	ChannelID string              `json:"channelId"`
	Messages  []ChannelMessageDto `json:"messages"`
	HasMore   bool                `json:"hasMore"`
}

// ChannelMsgSendReq represents POST /channel_msg/send input.
type ChannelMsgSendReq struct {
	OperatorUserID  string   `json:"-"`
	GuildID         string   `json:"guildId"`
	ChannelID       string   `json:"channelId"`
	ClientMsgID     string   `json:"clientMsgId"`
	Kind            string   `json:"kind"`
	Content         string   `json:"content"`
	ImageURL        string   `json:"imageUrl,omitempty"`
	ImageWidth      int      `json:"imageWidth,omitempty"`
	ImageHeight     int      `json:"imageHeight,omitempty"`
	InviteChannelID string   `json:"inviteChannelId"`
	ReplyToId       string   `json:"replyToId"`
	Mentions        []string `json:"mentions"`
	Password        string   `json:"password"`
}

// ChannelMsgSendResp represents POST /channel_msg/send output.
type ChannelMsgSendResp struct {
	Message ChannelMessageDto `json:"message"`
}

// ChannelMsgReactReq represents POST /channel_msg/react input.
type ChannelMsgReactReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	MessageID      string `json:"messageId"`
	Emoji          string `json:"emoji"`
	Add            bool   `json:"add"`
	Password       string `json:"password,omitempty"`
}

// ChannelMsgReactResp represents POST /channel_msg/react output.
type ChannelMsgReactResp struct {
	Message ChannelMessageDto `json:"message"`
}

// ChannelMsgPinReq represents POST /channel_msg/pin input.
type ChannelMsgPinReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	MessageID      string `json:"messageId"`
	Pinned         bool   `json:"pinned"`
}

// ChannelMsgPinResp represents POST /channel_msg/pin output.
type ChannelMsgPinResp struct {
	Message ChannelMessageDto `json:"message"`
}

// ChannelMsgDeleteReq represents POST /channel_msg/delete input.
type ChannelMsgDeleteReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	MessageID      string `json:"messageId"`
}

// ChannelMsgDeleteResp represents POST /channel_msg/delete output.
type ChannelMsgDeleteResp struct {
	GuildID   string `json:"guildId"`
	ChannelID string `json:"channelId"`
	MessageID string `json:"messageId"`
}

// ChannelMsgSearchReq represents POST /channel_msg/search input.
type ChannelMsgSearchReq struct {
	OperatorUserID string `json:"-"`
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	Keyword        string `json:"keyword"`
	Limit          int64  `json:"limit"`
	Password       string `json:"password,omitempty"`
}

// ChannelMsgSearchResp represents POST /channel_msg/search output.
type ChannelMsgSearchResp struct {
	Messages []ChannelMessageDto `json:"messages"`
}

// UploadMediaReq represents POST /media/upload input.
type UploadMediaReq struct {
	OperatorUserID string `json:"-"`
	DataBase64     string `json:"dataBase64"`
	MimeType       string `json:"mimeType"`
	Width          int    `json:"width"`
	Height         int    `json:"height"`
}

// UploadMediaResp represents POST /media/upload output.
type UploadMediaResp struct {
	MediaID   string `json:"mediaId"`
	URL       string `json:"url"`
	MimeType  string `json:"mimeType"`
	SizeBytes int64  `json:"sizeBytes"`
	Width     int    `json:"width"`
	Height    int    `json:"height"`
}
