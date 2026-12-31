// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package dto

// UserProfileDTO represents a visibility-projected user profile.
type UserProfileDTO struct {
	UserID          string   `json:"userID"`
	Account         string   `json:"account"`
	Nickname        string   `json:"nickname"`
	EmployeeNo      string   `json:"employeeNo,omitempty"`
	Email           string   `json:"email,omitempty"`
	Phone           string   `json:"phone,omitempty"`
	JobTitle        string   `json:"jobTitle,omitempty"`
	Signature       string   `json:"signature,omitempty"`
	AvatarURL       string   `json:"avatarURL,omitempty"`
	PrimaryDeptIDs  []string `json:"primaryDeptIDs,omitempty"`
	DepartmentNames []string `json:"departmentNames,omitempty"`
	InOrgDirectory  bool     `json:"inOrgDirectory"`
	Status          int32    `json:"status"`
	UpdatedAtMs     int64    `json:"updatedAtMs"`
}

// OrgDepartmentDTO describes an organization tree department node.
type OrgDepartmentDTO struct {
	DescendantMemberCount *int   `json:"descendantMemberCount,omitempty"`
	DeptID                string `json:"deptID"`
	DeptCode              string `json:"deptCode,omitempty"`
	ParentID              string `json:"parentID"`
	Name                  string `json:"name"`
	AncestorPath          string `json:"ancestorPath"`
	SortOrder             int32  `json:"sortOrder"`
	MemberVisibility      string `json:"memberVisibility,omitempty"`
	Version               int64  `json:"version"`
}

// OrgEmployeeRecordDTO represents an immutable employment history entry.
type OrgEmployeeRecordDTO struct {
	RecordID      string   `json:"recordID"`
	OrgCode       string   `json:"orgCode,omitempty"`
	EmployeeNo    string   `json:"employeeNo"`
	JobTitle      string   `json:"jobTitle,omitempty"`
	DeptNames     []string `json:"deptNames,omitempty"`
	Status        int32    `json:"status"` // 1=active, 2=removed
	JoinedAtMs    int64    `json:"joinedAtMs"`
	RemovedAtMs   int64    `json:"removedAtMs,omitempty"`
	RemovedReason string   `json:"removedReason,omitempty"`
}

// DeptMemberDTO represents a department member entry paired with their visible profile.
type DeptMemberDTO struct {
	DeptID    string         `json:"deptID"`
	IsLeader  bool           `json:"isLeader"`
	SortOrder int32          `json:"sortOrder"`
	Profile   UserProfileDTO `json:"profile"`
}

// ContactRelationDTO represents a directional contact relation between two users.
type ContactRelationDTO struct {
	OwnerUserID  string          `json:"ownerUserID"`
	TargetUserID string          `json:"targetUserID"`
	Remark       string          `json:"remark"`
	IsFavorite   bool            `json:"isFavorite"`
	IsIntimate   bool            `json:"isIntimate"`
	IsBlocked    bool            `json:"isBlocked"`
	GroupIDs     []string        `json:"groupIDs"`
	SourceType   int32           `json:"sourceType"`
	CreatedAtMs  int64           `json:"createdAtMs"`
	UpdatedAtMs  int64           `json:"updatedAtMs"`
	Profile      *UserProfileDTO `json:"profile,omitempty"`
}

// ContactGroupDTO describes a user's personal contact group.
type ContactGroupDTO struct {
	GroupID     string `json:"groupID"`
	Name        string `json:"name"`
	SortOrder   int32  `json:"sortOrder"`
	UpdatedAtMs int64  `json:"updatedAtMs"`
}

// ContactRequestDTO describes an incoming or outgoing contact friend request.
type ContactRequestDTO struct {
	RequestID   string          `json:"requestID"`
	FromUserID  string          `json:"fromUserID"`
	ToUserID    string          `json:"toUserID"`
	Greeting    string          `json:"greeting"`
	Status      int32           `json:"status"` // 0=pending, 1=accepted, 2=rejected
	CreatedAtMs int64           `json:"createdAtMs"`
	HandledAtMs int64           `json:"handledAtMs"`
	FromProfile *UserProfileDTO `json:"fromProfile,omitempty"`
	ToProfile   *UserProfileDTO `json:"toProfile,omitempty"`
}

// GetUserProfileReq represents POST /user/get_profile input.
type GetUserProfileReq struct {
	OperatorUserID string `json:"operatorUserID"`
	TargetUserID   string `json:"targetUserID"`
}

// GetUserProfileResp represents POST /user/get_profile output.
type GetUserProfileResp struct {
	Profile    UserProfileDTO         `json:"profile"`
	Relation   *ContactRelationDTO    `json:"relation,omitempty"`
	OrgHistory []OrgEmployeeRecordDTO `json:"orgHistory,omitempty"`
}

// UpdateUserProfileReq represents POST /user/update_profile input.
type UpdateUserProfileReq struct {
	UserID    string  `json:"userID"`
	Nickname  *string `json:"nickname,omitempty"`
	Signature *string `json:"signature,omitempty"`
	Email     *string `json:"email,omitempty"`
	Phone     *string `json:"phone,omitempty"`
	AvatarURL *string `json:"avatarURL,omitempty"`
}

// UpdateUserProfileResp represents POST /user/update_profile output.
type UpdateUserProfileResp struct {
	Profile UserProfileDTO `json:"profile"`
}

// SearchDirectoryReq represents POST /directory/search input.
type SearchDirectoryReq struct {
	OperatorUserID string `json:"operatorUserID"`
	Keyword        string `json:"keyword"`
	DeptID         string `json:"deptID,omitempty"`
	Scope          string `json:"scope,omitempty"` // "all" | "org" | "contacts" | "exact"
	Offset         int64  `json:"offset,omitempty"`
	Limit          int64  `json:"limit,omitempty"`
}

// SearchDirectoryResp represents POST /directory/search output.
type SearchDirectoryResp struct {
	Total int64            `json:"total"`
	Users []UserProfileDTO `json:"users"`
}

// GetOrgTreeReq represents POST /directory/get_org_tree input.
type GetOrgTreeReq struct {
	OperatorUserID string `json:"operatorUserID"`
	ClientVersion  int64  `json:"clientVersion,omitempty"`
}

// GetOrgTreeResp represents POST /directory/get_org_tree output.
type GetOrgTreeResp struct {
	TreeVersion      int64              `json:"treeVersion"`
	NotModified      bool               `json:"notModified"`
	MemberVisibility string             `json:"memberVisibility,omitempty"`
	Departments      []OrgDepartmentDTO `json:"departments"`
}

// GetDeptMembersReq represents POST /directory/get_dept_members input.
type GetDeptMembersReq struct {
	OperatorUserID string `json:"operatorUserID"`
	DeptID         string `json:"deptID"`
	Offset         int64  `json:"offset,omitempty"`
	Limit          int64  `json:"limit,omitempty"`
}

// GetDeptMembersResp represents POST /directory/get_dept_members output.
type GetDeptMembersResp struct {
	DeptID     string          `json:"deptID"`
	Total      int64           `json:"total"`
	Members    []DeptMemberDTO `json:"members"`
	Restricted bool            `json:"restricted,omitempty"`
}

// SyncContactSnapshotReq represents POST /contact/sync_snapshot input.
type SyncContactSnapshotReq struct {
	UserID         string `json:"userID"`
	UpdatedAfterMs int64  `json:"updatedAfterMs,omitempty"`
}

// SyncContactSnapshotResp represents POST /contact/sync_snapshot output.
type SyncContactSnapshotResp struct {
	ServerTimeMs int64                `json:"serverTimeMs"`
	Contacts     []ContactRelationDTO `json:"contacts"`
	Groups       []ContactGroupDTO    `json:"groups"`
	PendingCount int64                `json:"pendingCount"`
}

// UpsertContactRelationReq represents POST /contact/upsert_relation input.
type UpsertContactRelationReq struct {
	OwnerUserID  string   `json:"ownerUserID"`
	TargetUserID string   `json:"targetUserID"`
	Remark       *string  `json:"remark,omitempty"`
	IsFavorite   *bool    `json:"isFavorite,omitempty"`
	IsIntimate   *bool    `json:"isIntimate,omitempty"`
	IsBlocked    *bool    `json:"isBlocked,omitempty"`
	GroupIDs     []string `json:"groupIDs,omitempty"`
	HasGroupIDs  bool     `json:"hasGroupIDs,omitempty"`
}

// UpsertContactRelationResp represents POST /contact/upsert_relation output.
type UpsertContactRelationResp struct {
	Relation ContactRelationDTO `json:"relation"`
}

// RemoveContactRelationReq represents POST /contact/remove_relation input.
type RemoveContactRelationReq struct {
	OwnerUserID  string `json:"ownerUserID"`
	TargetUserID string `json:"targetUserID"`
}

// RemoveContactRelationResp represents POST /contact/remove_relation output.
type RemoveContactRelationResp struct {
	Removed bool `json:"removed"`
}

// ManageContactGroupReq represents POST /contact/manage_group input.
type ManageContactGroupReq struct {
	OwnerUserID string `json:"ownerUserID"`
	Action      string `json:"action"` // "create" | "rename" | "reorder" | "delete"
	GroupID     string `json:"groupID,omitempty"`
	Name        string `json:"name,omitempty"`
	SortOrder   int32  `json:"sortOrder,omitempty"`
}

// ManageContactGroupResp represents POST /contact/manage_group output.
type ManageContactGroupResp struct {
	Group  *ContactGroupDTO  `json:"group,omitempty"`
	Groups []ContactGroupDTO `json:"groups"`
}

// SendContactRequestReq represents POST /contact/send_request input.
type SendContactRequestReq struct {
	FromUserID string `json:"fromUserID"`
	ToUserID   string `json:"toUserID"`
	Greeting   string `json:"greeting,omitempty"`
}

// SendContactRequestResp represents POST /contact/send_request output.
type SendContactRequestResp struct {
	Request      *ContactRequestDTO  `json:"request,omitempty"`
	AutoAccepted bool                `json:"autoAccepted"`
	Relation     *ContactRelationDTO `json:"relation,omitempty"`
}

// HandleContactRequestReq represents POST /contact/handle_request input.
type HandleContactRequestReq struct {
	OperatorUserID string `json:"operatorUserID"`
	RequestID      string `json:"requestID"`
	Accept         bool   `json:"accept"`
}

// HandleContactRequestResp represents POST /contact/handle_request output.
type HandleContactRequestResp struct {
	Request  ContactRequestDTO   `json:"request"`
	Relation *ContactRelationDTO `json:"relation,omitempty"`
}

// ListContactRequestsReq represents POST /contact/list_requests input.
type ListContactRequestsReq struct {
	UserID string `json:"userID"`
	Limit  int64  `json:"limit,omitempty"`
}

// ListContactRequestsResp represents POST /contact/list_requests output.
type ListContactRequestsResp struct {
	Requests     []ContactRequestDTO `json:"requests"`
	PendingCount int64               `json:"pendingCount"`
}

// CheckBlockedReq checks whether OwnerUserID has blocked TargetUserID.
type CheckBlockedReq struct {
	OwnerUserID  string `json:"ownerUserID"`
	TargetUserID string `json:"targetUserID"`
}

// CheckBlockedResp reports whether the target user is blocked.
type CheckBlockedResp struct {
	Blocked bool `json:"blocked"`
}
