// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

import "strings"

// CanonicalDmThreadID computes the deterministic 1v1 thread ID for two distinct user IDs.
func CanonicalDmThreadID(userA, userB string) (threadID, lowUserID, highUserID string) {
	a := strings.TrimSpace(userA)
	b := strings.TrimSpace(userB)
	if a <= b {
		return "dm_" + a + "_" + b, a, b
	}
	return "dm_" + b + "_" + a, b, a
}

// DmThread represents a 1v1 direct message conversation in `dm_thread`.
type DmThread struct {
	ThreadID    string   `bson:"thread_id"`
	UserIDs     []string `bson:"user_ids"` // canonical 2-element sorted pair [lowUserID, highUserID]
	IsSystem    bool     `bson:"is_system"`
	SystemBadge string   `bson:"system_badge,omitempty"`
	LastSeq     int64    `bson:"last_seq"`
	LastPreview string   `bson:"last_preview"`
	LastMsgAtMs int64    `bson:"last_msg_at_ms"`
	CreatedAtMs int64    `bson:"created_at_ms"`
	UpdatedAtMs int64    `bson:"updated_at_ms"`
}

// PeerOf returns the peer userID in a 1v1 thread for viewerUserID, or ("", false) if viewerUserID is not a participant.
func (t *DmThread) PeerOf(viewerUserID string) (string, bool) {
	if t == nil || len(t.UserIDs) != 2 {
		return "", false
	}
	v := strings.TrimSpace(viewerUserID)
	if t.UserIDs[0] == v {
		return t.UserIDs[1], true
	}
	if t.UserIDs[1] == v {
		return t.UserIDs[0], true
	}
	return "", false
}

// DmThreadMemberState stores per-participant open/closed visibility and read cursor in `dm_thread_member`.
type DmThreadMemberState struct {
	ThreadID      string `bson:"thread_id"`
	UserID        string `bson:"user_id"`
	PeerUserID    string `bson:"peer_user_id"`
	Closed        bool   `bson:"closed"`
	VisibilitySeq int64  `bson:"visibility_seq"` // Thread sequence when visibility was last decided.
	FromMessage   bool   `bson:"-" json:"-"`     // Write intent only. Explicit user actions win at equal sequence.
	LastReadSeq   int64  `bson:"last_read_seq"`
	UpdatedAtMs   int64  `bson:"updated_at_ms"`
}

// DmUnreadRange selects committed messages in (AfterSeq, ThroughSeq] for a thread snapshot.
type DmUnreadRange struct {
	ThreadID             string
	AfterSeq, ThroughSeq int64
}

// DmMessage represents a 1v1 direct message in `dm_message`.
type DmMessage struct {
	MessageID         string            `bson:"message_id"`
	ThreadID          string            `bson:"thread_id"`
	ClientMsgID       string            `bson:"client_msg_id,omitempty"`
	IndexPending      bool              `bson:"index_pending,omitempty" json:"-"` // Absent on legacy and completed sends.
	SkipDelivery      bool              `bson:"skip_delivery,omitempty" json:"-"` // Pending offline index repair only.
	Seq               int64             `bson:"seq"`
	SenderUserID      string            `bson:"sender_user_id"`
	SenderNickname    string            `bson:"sender_nickname"`
	SenderAvatarURL   string            `bson:"sender_avatar_url,omitempty"`
	Kind              string            `bson:"kind"` // "text" | "voice_invite" | "image" | "sticker"
	Content           string            `bson:"content"`
	ImageURL          string            `bson:"image_url,omitempty"`
	ImageWidth        int               `bson:"image_width,omitempty"`
	ImageHeight       int               `bson:"image_height,omitempty"`
	InviteGuildID     string            `bson:"invite_guild_id,omitempty"`
	InviteChannelID   string            `bson:"invite_channel_id,omitempty"`
	InviteChannelName string            `bson:"invite_channel_name,omitempty"`
	ReplyToID         string            `bson:"reply_to_id,omitempty"`
	ReplyPreview      string            `bson:"reply_preview,omitempty"`
	Reactions         []MessageReaction `bson:"reactions"`
	CreatedAtMs       int64             `bson:"created_at_ms"`
}
