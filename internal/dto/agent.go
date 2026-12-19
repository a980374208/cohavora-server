// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// LiveKitInfo carries LiveKit connection details for an AI room agent.
type LiveKitInfo struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

// ExistingAgentInfo describes an online AI agent currently bound to a meeting room.
type ExistingAgentInfo struct {
	Identity       string `json:"identity"`
	Name           string `json:"name"`
	OwnerUserID    string `json:"ownerUserID"`
	Role           string `json:"role"`
	State          string `json:"state"`
	TargetLanguage string `json:"targetLanguage"`
}

// RequestAgentTokenReq represents POST /meeting/request_agent_token input.
type RequestAgentTokenReq struct {
	MeetingID      string `json:"meetingID"`
	UserID         string `json:"userID"`
	Role           string `json:"role"`
	DisplayName    string `json:"displayName"`
	SourceLanguage string `json:"sourceLanguage"`
	TargetLanguage string `json:"targetLanguage"`
	ForceTakeover  bool   `json:"forceTakeover"`
}

// RequestAgentTokenResp represents POST /meeting/request_agent_token output.
type RequestAgentTokenResp struct {
	MeetingID             string             `json:"meetingID,omitempty"`
	AgentIdentity         string             `json:"agentIdentity,omitempty"`
	LiveKit               *LiveKitInfo       `json:"liveKit,omitempty"`
	ExpiresAtSeconds      int64              `json:"expiresAtSeconds,omitempty"`
	ReplacedAgentIdentity string             `json:"replacedAgentIdentity,omitempty"`
	Conflict              bool               `json:"conflict,omitempty"`
	ExistingAgent         *ExistingAgentInfo `json:"existingAgent,omitempty"`
}

// GetAgentStatusReq represents POST /meeting/get_agent_status input.
type GetAgentStatusReq struct {
	MeetingID string `json:"meetingID"`
	UserID    string `json:"userID"`
}

// GetAgentStatusResp represents POST /meeting/get_agent_status output.
type GetAgentStatusResp struct {
	MeetingID      string              `json:"meetingID"`
	HasOnlineAgent bool                `json:"hasOnlineAgent"`
	Agents         []ExistingAgentInfo `json:"agents"`
}
