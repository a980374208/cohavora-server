// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// DmThreadDto describes a 1v1 direct message conversation projected for the caller.
type DmThreadDto struct {
	ThreadID      string `json:"threadId"`
	PeerUserID    string `json:"peerUserId"`
	PeerNickname  string `json:"peerNickname"`
	PeerSignature string `json:"peerSignature"`
	PeerAvatarURL string `json:"peerAvatarUrl,omitempty"`
	IsSystem      bool   `json:"isSystem"`
	SystemBadge   string `json:"systemBadge"`
	Online        bool   `json:"online"`
	LastSeq       int64  `json:"lastSeq"`
	LastPreview   string `json:"lastPreview"`
	LastMsgAtMs   int64  `json:"lastMsgAtMs"`
	LastReadSeq   int64  `json:"lastReadSeq"`
	UnreadCount   int64  `json:"unreadCount"`
}

// DmMessageDto describes a 1v1 direct message.
type DmMessageDto struct {
	MessageID         string               `json:"messageId"`
	ThreadID          string               `json:"threadId"`
	Seq               int64                `json:"seq"`
	SenderUserID      string               `json:"senderUserId"`
	SenderNickname    string               `json:"senderNickname"`
	SenderAvatarURL   string               `json:"senderAvatarUrl,omitempty"`
	Kind              string               `json:"kind"`
	Content           string               `json:"content"`
	ImageURL          string               `json:"imageUrl,omitempty"`
	ImageWidth        int                  `json:"imageWidth,omitempty"`
	ImageHeight       int                  `json:"imageHeight,omitempty"`
	InviteGuildID     string               `json:"inviteGuildId"`
	InviteChannelID   string               `json:"inviteChannelId"`
	InviteChannelName string               `json:"inviteChannelName"`
	ReplyToId         string               `json:"replyToId"`
	ReplyPreview      string               `json:"replyPreview"`
	Reactions         []MessageReactionDto `json:"reactions"`
	CreatedAtMs       int64                `json:"createdAtMs"`
}

// DmMessageCreatedEvent is the durable WebSocket payload pushed on `dm.message_created`.
type DmMessageCreatedEvent struct {
	DmMessageDto
	Thread  DmThreadDto  `json:"thread"`
	Message DmMessageDto `json:"message"`
}

// ListDmThreadsReq represents POST /dm/list_threads input.
type ListDmThreadsReq struct {
	OperatorUserID string `json:"-"`
}

// ListDmThreadsResp represents POST /dm/list_threads output.
type ListDmThreadsResp struct {
	Threads []DmThreadDto `json:"threads"`
}

// OpenDmThreadReq represents POST /dm/open_thread input.
type OpenDmThreadReq struct {
	OperatorUserID string `json:"-"`
	PeerUserID     string `json:"peerUserId"`
	MarkReadSeq    *int64 `json:"markReadSeq"`
	Closed         bool   `json:"closed"`
}

// OpenDmThreadResp represents POST /dm/open_thread output.
type OpenDmThreadResp struct {
	Thread DmThreadDto `json:"thread"`
}

// DmHistoryReq represents POST /dm/history input.
type DmHistoryReq struct {
	OperatorUserID string `json:"-"`
	ThreadID       string `json:"threadId"`
	BeforeSeq      int64  `json:"beforeSeq"`
	Limit          int64  `json:"limit"`
}

// DmHistoryResp represents POST /dm/history output.
type DmHistoryResp struct {
	ThreadID string         `json:"threadId"`
	Messages []DmMessageDto `json:"messages"`
	HasMore  bool           `json:"hasMore"`
}

// DmSendReq represents POST /dm/send input.
type DmSendReq struct {
	OperatorUserID    string `json:"-"`
	ThreadID          string `json:"threadId"`
	PeerUserID        string `json:"peerUserId"`
	ClientMsgID       string `json:"clientMsgId"`
	Kind              string `json:"kind"`
	Content           string `json:"content"`
	ImageURL          string `json:"imageUrl,omitempty"`
	ImageWidth        int    `json:"imageWidth,omitempty"`
	ImageHeight       int    `json:"imageHeight,omitempty"`
	InviteGuildID     string `json:"inviteGuildId"`
	InviteChannelID   string `json:"inviteChannelId"`
	InviteChannelName string `json:"inviteChannelName"`
	ReplyToId         string `json:"replyToId"`
}

// DmSendResp represents POST /dm/send output.
type DmSendResp struct {
	Thread  DmThreadDto  `json:"thread"`
	Message DmMessageDto `json:"message"`
}
