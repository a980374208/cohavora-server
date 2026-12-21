// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// AdminLoginReq represents POST /admin/login input.
type AdminLoginReq struct {
	Account  string `json:"account"`
	Password string `json:"password"`
}

// AdminLoginResp represents POST /admin/login output.
type AdminLoginResp struct {
	AdminAccount string `json:"adminAccount"`
	AdminToken   string `json:"adminToken"`
	Nickname     string `json:"nickname"`
}

// AdminLogoutResp represents POST /admin/logout output.
type AdminLogoutResp struct {
	Ok bool `json:"ok"`
}

// AdminMeResp represents GET /admin/me output.
type AdminMeResp struct {
	UserID        string `json:"userID"`
	Account       string `json:"account"`
	Nickname      string `json:"nickname"`
	FoundersCount int    `json:"foundersCount"`
}

// ForceLogoutUserReq represents POST /admin/user/force_logout input.
type ForceLogoutUserReq struct {
	UserID         string `json:"userID"`
	Reason         string `json:"reason,omitempty"`
	BumpEpoch      *bool  `json:"bumpEpoch,omitempty"`
	OperatorUserID string `json:"-"`
}

// ImportUsersResp summarizes a bulk JSON or XLSX user & department import batch.
type ImportUsersResp struct {
	ImportedCount     int      `json:"importedCount"`
	CreatedCount      int      `json:"createdCount"`
	UpdatedCount      int      `json:"updatedCount"`
	TreeVersion       int64    `json:"treeVersion"`
	CreatedUserIDs    []string `json:"createdUserIDs,omitempty"`
	UpdatedUserIDs    []string `json:"updatedUserIDs,omitempty"`
	CreatedDeptPaths  []string `json:"createdDeptPaths,omitempty"`
	OrgTreeNotifiedTo int64    `json:"orgTreeNotifiedTo,omitempty"`
}
