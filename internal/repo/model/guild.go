// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

import "strings"

// Guild permission bitmask flags (int64).
const (
	PermViewChannel         int64 = 1 << 0  // 1
	PermSendMessages        int64 = 1 << 1  // 2
	PermManageMessages      int64 = 1 << 2  // 4
	PermManageTextChannels  int64 = 1 << 3  // 8
	PermConnectVoice        int64 = 1 << 4  // 16
	PermSpeakVoice          int64 = 1 << 5  // 32
	PermShareScreen         int64 = 1 << 6  // 64
	PermKickVoiceMembers    int64 = 1 << 7  // 128
	PermManageVoiceChannels int64 = 1 << 8  // 256
	PermCreateInvite        int64 = 1 << 9  // 512
	PermManageRoles         int64 = 1 << 10 // 1024
	PermAdministrator       int64 = 1 << 11 // 2048
	PermUploadFiles         int64 = 1 << 12 // 4096
	PermMentionEveryone     int64 = 1 << 13 // 8192
	PermAddReactions        int64 = 1 << 14 // 16384
	PermReplyPosts          int64 = 1 << 15 // 32768
	PermPassiveConnectVoice int64 = 1 << 16 // 65536
	PermPlaySoundtrack      int64 = 1 << 17 // 131072
	PermServerDeafenMembers int64 = 1 << 18 // 262144
	PermServerMuteMembers   int64 = 1 << 19 // 524288
	PermUseVoiceActivity    int64 = 1 << 20 // 1048576
	PermStartRecording      int64 = 1 << 21 // 2097152
	PermStartTeamUp         int64 = 1 << 22 // 4194304

	PermAll                    int64 = (1 << 23) - 1
	PermExtendedMemberDefaults int64 = PermUploadFiles | PermAddReactions | PermReplyPosts |
		PermPassiveConnectVoice | PermPlaySoundtrack | PermUseVoiceActivity |
		PermStartRecording | PermStartTeamUp
	PermDefaultMember     int64 = PermViewChannel | PermSendMessages | PermConnectVoice | PermSpeakVoice | PermShareScreen | PermCreateInvite | PermExtendedMemberDefaults
	PermDefaultTextAdmin  int64 = PermDefaultMember | PermManageMessages | PermManageTextChannels | PermCreateInvite | PermMentionEveryone
	PermDefaultVoiceAdmin int64 = PermDefaultMember | PermKickVoiceMembers | PermManageVoiceChannels | PermCreateInvite | PermServerDeafenMembers | PermServerMuteMembers
)

// Channel permission overwrite target types.
const (
	ChannelOverwriteTargetEveryone = "everyone"
	ChannelOverwriteTargetRole     = "role"
	ChannelOverwriteTargetMember   = "member"
)

// System role keys.
const (
	RoleKeyAdmin      = "admin"
	RoleKeyTextAdmin  = "text_admin"
	RoleKeyVoiceAdmin = "voice_admin"
	RoleKeyMember     = "member"
	RoleKeyCustom     = "custom"
)

// Guild channel kinds.
const (
	ChannelKindCategory = "category"
	ChannelKindText     = "text"
	ChannelKindVoice    = "voice"
)

// Channel and DM message kinds.
const (
	MessageKindText        = "text"
	MessageKindVoiceInvite = "voice_invite"
	MessageKindImage       = "image"
	MessageKindSticker     = "sticker"
)

// Guild creation template keys.
const (
	GuildTemplateFree        = "free"
	GuildTemplateFriendsPlay = "friends_play"
	GuildTemplateClanGuild   = "clan_guild"
	GuildTemplateCommunity   = "community"
	GuildTemplateFanClub     = "fan_club"
	GuildTemplateStudyHub    = "study_hub"
)

// DefaultSystemRoleSpec describes one of the 4 seeded system roles for every new guild.
type DefaultSystemRoleSpec struct {
	Key         string
	Name        string
	ColorHex    string
	Permissions int64
	Position    int32
}

// DefaultSystemRoleSpecs returns the 4 canonical system roles ordered from highest to lowest position.
func DefaultSystemRoleSpecs() []DefaultSystemRoleSpec {
	return []DefaultSystemRoleSpec{
		{
			Key:         RoleKeyAdmin,
			Name:        "管理员",
			ColorHex:    "#FF6B6B",
			Permissions: PermAll,
			Position:    100,
		},
		{
			Key:         RoleKeyTextAdmin,
			Name:        "文字频道管理员",
			ColorHex:    "#5C8AFF",
			Permissions: PermDefaultTextAdmin,
			Position:    80,
		},
		{
			Key:         RoleKeyVoiceAdmin,
			Name:        "语音频道管理员",
			ColorHex:    "#2ECC71",
			Permissions: PermDefaultVoiceAdmin,
			Position:    70,
		},
		{
			Key:         RoleKeyMember,
			Name:        "普通成员",
			ColorHex:    "#94A3B8",
			Permissions: PermDefaultMember,
			Position:    10,
		},
	}
}

// TemplateChannelSpec describes a seeded text or voice channel inside a template.
type TemplateChannelSpec struct {
	Name      string
	UserLimit int32
}

// GuildTemplateSpec describes the default text and voice channels created for a templateKey.
type GuildTemplateSpec struct {
	Key           string
	TextChannels  []TemplateChannelSpec
	VoiceChannels []TemplateChannelSpec
}

// NormalizeGuildTemplateKey normalizes raw to one of the 6 supported template keys, defaulting to "free".
func NormalizeGuildTemplateKey(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GuildTemplateFriendsPlay:
		return GuildTemplateFriendsPlay
	case GuildTemplateClanGuild:
		return GuildTemplateClanGuild
	case GuildTemplateCommunity:
		return GuildTemplateCommunity
	case GuildTemplateFanClub:
		return GuildTemplateFanClub
	case GuildTemplateStudyHub:
		return GuildTemplateStudyHub
	default:
		return GuildTemplateFree
	}
}

// ResolveGuildTemplateSpec returns the channel layout for templateKey.
func ResolveGuildTemplateSpec(templateKey string) GuildTemplateSpec {
	switch NormalizeGuildTemplateKey(templateKey) {
	case GuildTemplateFriendsPlay:
		return GuildTemplateSpec{
			Key: GuildTemplateFriendsPlay,
			TextChannels: []TemplateChannelSpec{
				{Name: "综合大厅"},
				{Name: "组队开黑"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "开黑 1 房"},
				{Name: "双人黑屋", UserLimit: 2},
				{Name: "挂机摸鱼区"},
			},
		}
	case GuildTemplateClanGuild:
		return GuildTemplateSpec{
			Key: GuildTemplateClanGuild,
			TextChannels: []TemplateChannelSpec{
				{Name: "公会公告"},
				{Name: "战术讨论"},
				{Name: "战绩墙"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "指挥大厅"},
				{Name: "一队语音"},
				{Name: "二队语音"},
				{Name: "替补休息室"},
			},
		}
	case GuildTemplateCommunity:
		return GuildTemplateSpec{
			Key: GuildTemplateCommunity,
			TextChannels: []TemplateChannelSpec{
				{Name: "欢迎与规则"},
				{Name: "综合广场"},
				{Name: "资源分享"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "茶话会"},
				{Name: "放映厅"},
			},
		}
	case GuildTemplateFanClub:
		return GuildTemplateSpec{
			Key: GuildTemplateFanClub,
			TextChannels: []TemplateChannelSpec{
				{Name: "动态速递"},
				{Name: "应援打卡"},
				{Name: "作品二创"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "直播连麦房"},
				{Name: "听歌陪伴"},
			},
		}
	case GuildTemplateStudyHub:
		return GuildTemplateSpec{
			Key: GuildTemplateStudyHub,
			TextChannels: []TemplateChannelSpec{
				{Name: "资料库"},
				{Name: "每日打卡"},
				{Name: "答疑互助"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "静音自习室"},
				{Name: "讨论研讨室"},
			},
		}
	default:
		return GuildTemplateSpec{
			Key: GuildTemplateFree,
			TextChannels: []TemplateChannelSpec{
				{Name: "文字频道"},
			},
			VoiceChannels: []TemplateChannelSpec{
				{Name: "语音频道"},
			},
		}
	}
}

const (
	guildVoiceRoomPrefix = "guild_"
	guildVoiceRoomSep    = "_vc_"
)

// FormatGuildVoiceRoomName formats the deterministic LiveKit room name `guild_<guildId>_vc_<channelId>`.
func FormatGuildVoiceRoomName(guildID, channelID string) string {
	return guildVoiceRoomPrefix + strings.TrimSpace(guildID) + guildVoiceRoomSep + strings.TrimSpace(channelID)
}

// ParseGuildVoiceRoomName parses a `guild_<guildId>_vc_<channelId>` LiveKit room name.
func ParseGuildVoiceRoomName(roomName string) (guildID, channelID string, ok bool) {
	trimmed := strings.TrimSpace(roomName)
	if !strings.HasPrefix(trimmed, guildVoiceRoomPrefix) {
		return "", "", false
	}
	rest := trimmed[len(guildVoiceRoomPrefix):]
	idx := strings.Index(rest, guildVoiceRoomSep)
	if idx <= 0 {
		return "", "", false
	}
	guildID = strings.TrimSpace(rest[:idx])
	channelID = strings.TrimSpace(rest[idx+len(guildVoiceRoomSep):])
	if guildID == "" || channelID == "" || strings.ContainsAny(guildID, " \t\r\n/") || strings.ContainsAny(channelID, " \t\r\n/") {
		return "", "", false
	}
	return guildID, channelID, true
}

// IsGuildVoiceRoomName reports whether roomName is a community guild voice channel room (`guild_<guildId>_vc_<channelId>`).
func IsGuildVoiceRoomName(roomName string) bool {
	_, _, ok := ParseGuildVoiceRoomName(roomName)
	return ok
}

// Guild represents a community server document in `guild`.
type Guild struct {
	GuildID     string `bson:"guild_id"`
	Name        string `bson:"name"`
	IconText    string `bson:"icon_text"`
	IconColor   string `bson:"icon_color"`
	IconURL     string `bson:"icon_url,omitempty"`
	Description string `bson:"description"`
	OwnerUserID string `bson:"owner_user_id"`
	TemplateKey string `bson:"template_key"`
	RegionTag   string `bson:"region_tag"`
	InviteCode  string `bson:"invite_code"`
	InviteOnly  bool   `bson:"invite_only,omitempty"`
	CreatedAtMs int64  `bson:"created_at_ms"`
	UpdatedAtMs int64  `bson:"updated_at_ms"`
}

// GuildRole represents a permission role in `guild_role`.
type GuildRole struct {
	RoleID      string `bson:"role_id"`
	GuildID     string `bson:"guild_id"`
	Key         string `bson:"key"`
	Name        string `bson:"name"`
	Description string `bson:"description,omitempty"`
	ColorHex    string `bson:"color_hex"`
	Permissions int64  `bson:"permissions"`
	Position    int32  `bson:"position"`
	Hoist       bool   `bson:"hoist,omitempty"`
	Mentionable bool   `bson:"mentionable,omitempty"`
	IsSystem    bool   `bson:"is_system"`
	CreatedAtMs int64  `bson:"created_at_ms"`
}

// GuildBan represents a banned user entry in `guild_ban`.
type GuildBan struct {
	GuildID        string `bson:"guild_id"`
	UserID         string `bson:"user_id"`
	OperatorUserID string `bson:"operator_user_id"`
	Reason         string `bson:"reason,omitempty"`
	CreatedAtMs    int64  `bson:"created_at_ms"`
}

// ChannelPermOverwrite stores per-channel or per-category allow/deny permission bitmasks.
type ChannelPermOverwrite struct {
	TargetType string `bson:"target_type" json:"targetType"` // "everyone" | "role" | "member"
	TargetID   string `bson:"target_id" json:"targetId"`     // "everyone", roleId, or userId
	Allow      int64  `bson:"allow" json:"allow"`
	Deny       int64  `bson:"deny" json:"deny"`
}

// GuildChannel represents a category, text channel, or voice channel in `guild_channel`.
type GuildChannel struct {
	ChannelID        string                 `bson:"channel_id"`
	GuildID          string                 `bson:"guild_id"`
	ParentID         string                 `bson:"parent_id"`
	Kind             string                 `bson:"kind"` // "category" | "text" | "voice"
	Name             string                 `bson:"name"`
	Topic            string                 `bson:"topic"`
	Position         int32                  `bson:"position"`
	UserLimit        int32                  `bson:"user_limit"`
	BitrateKbps      int32                  `bson:"bitrate_kbps"`
	DefaultCollapsed    bool                   `bson:"default_collapsed"`
	ExposeVoicePresence bool                   `bson:"expose_voice_presence,omitempty"`
	PasswordHash        string                 `bson:"password_hash,omitempty"`
	Overwrites       []ChannelPermOverwrite `bson:"overwrites,omitempty"`
	LastMsgSeq       int64                  `bson:"last_msg_seq"`
	LastMsgPreview   string                 `bson:"last_msg_preview"`
	LastMsgAtMs      int64                  `bson:"last_msg_at_ms"`
	CreatedAtMs      int64                  `bson:"created_at_ms"`
	UpdatedAtMs      int64                  `bson:"updated_at_ms"`
}

// GuildMember represents a user's membership and assigned role IDs in `guild_member`.
type GuildMember struct {
	GuildID     string   `bson:"guild_id"`
	UserID      string   `bson:"user_id"`
	RoleIDs     []string `bson:"role_ids"`
	JoinedAtMs  int64    `bson:"joined_at_ms"`
	UpdatedAtMs int64    `bson:"updated_at_ms"`
}

// GuildInvite represents an invite code record in `guild_invite`.
type GuildInvite struct {
	InviteCode    string `bson:"invite_code"`
	GuildID       string `bson:"guild_id"`
	ChannelID     string `bson:"channel_id"`
	CreatorUserID string `bson:"creator_user_id"`
	CreatedAtMs   int64  `bson:"created_at_ms"`
}

// GuildMemberPref stores per-user guild-level notification & DM privacy settings in `guild_member_pref`.
type GuildMemberPref struct {
	GuildID             string `bson:"guild_id"`
	UserID              string `bson:"user_id"`
	Nickname            string `bson:"nickname"`
	MuteUntilMs         int64  `bson:"mute_until_ms"`
	AllowDirectMessages bool   `bson:"allow_direct_messages"`
	SuppressEveryone    bool   `bson:"suppress_everyone"`
	UpdatedAtMs         int64  `bson:"updated_at_ms"`
}

// GuildChannelPref stores per-user channel-level mute, follow, collapse, and read cursor state in `guild_channel_pref`.
type GuildChannelPref struct {
	GuildID          string `bson:"guild_id"`
	ChannelID        string `bson:"channel_id"`
	UserID           string `bson:"user_id"`
	MuteUntilMs      int64  `bson:"mute_until_ms"`
	Followed         bool   `bson:"followed"`
	Collapsed        bool   `bson:"collapsed"`
	HasCollapsedPref bool   `bson:"has_collapsed_pref"`
	LastReadSeq      int64  `bson:"last_read_seq"`
	UpdatedAtMs      int64  `bson:"updated_at_ms"`
}

// MessageReaction stores reaction users for a single emoji on a channel or DM message.
type MessageReaction struct {
	Emoji   string   `bson:"emoji"`
	UserIDs []string `bson:"user_ids"`
}

// ChannelMessage represents a persisted text or voice-channel chat message in `channel_message`.
type ChannelMessage struct {
	MessageID         string            `bson:"message_id"`
	GuildID           string            `bson:"guild_id"`
	ChannelID         string            `bson:"channel_id"`
	ClientMsgID       string            `bson:"client_msg_id,omitempty"`
	Seq               int64             `bson:"seq"`
	SenderUserID      string            `bson:"sender_user_id"`
	SenderNickname    string            `bson:"sender_nickname"`
	SenderAvatarURL   string            `bson:"sender_avatar_url,omitempty"`
	SenderRoleColor   string            `bson:"sender_role_color"`
	Kind              string            `bson:"kind"` // "text" | "voice_invite" | "image" | "sticker"
	Content           string            `bson:"content"`
	ImageURL          string            `bson:"image_url,omitempty"`
	ImageWidth        int               `bson:"image_width,omitempty"`
	ImageHeight       int               `bson:"image_height,omitempty"`
	InviteChannelID   string            `bson:"invite_channel_id,omitempty"`
	InviteChannelName string            `bson:"invite_channel_name,omitempty"`
	ReplyToID         string            `bson:"reply_to_id,omitempty"`
	ReplySenderName   string            `bson:"reply_sender_name,omitempty"`
	ReplyPreview      string            `bson:"reply_preview,omitempty"`
	Mentions          []string          `bson:"mentions"`
	Reactions         []MessageReaction `bson:"reactions"`
	Pinned            bool              `bson:"pinned"`
	CreatedAtMs       int64             `bson:"created_at_ms"`
	Deleted           bool              `bson:"deleted"`
}

// VoiceMemberState represents a user's live voice channel state cached in Redis (`om:guild:vc_state:<guildID>`).
type VoiceMemberState struct {
	GuildID        string `json:"guildId"`
	ChannelID      string `json:"channelId"`
	UserID         string `json:"userId"`
	Nickname       string `json:"nickname"`
	AvatarColor    string `json:"avatarColor"`
	RoleBadge      string `json:"roleBadge"`
	SelfMuted      bool   `json:"selfMuted"`
	SelfDeafened   bool   `json:"selfDeafened"`
	ServerMuted    bool   `json:"serverMuted"`
	ScreenSharing  bool   `json:"screenSharing"`
	ShareTitle     string `json:"shareTitle"`
	CameraOn       bool   `json:"cameraOn"`
	JoinedAtMs     int64  `json:"joinedAtMs"`
	JoinID         string `json:"joinId,omitempty"`
	RoomSID        string `json:"roomSid,omitempty"`
	ParticipantSID string `json:"participantSid,omitempty"`
}

// ActiveUserVoiceRef tracks the single active voice channel for a user (`om:user:active_vc:<userID>`).
type ActiveUserVoiceRef struct {
	GuildID   string `json:"guildId"`
	ChannelID string `json:"channelId"`
}
