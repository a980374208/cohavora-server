// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package org

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	// OrgPageSize is the fixed page size for paginated admin organization queries.
	OrgPageSize int64 = 100
	// OrgWriteDocument is the MongoDB `org_meta` document ID for pending WAL writes.
	OrgWriteDocument = "pending_org_write"
)

// OrgDeptPayload represents a department node in admin organization API payloads.
type OrgDeptPayload struct {
	DeptID           string `json:"deptID"`
	DeptCode         string `json:"deptCode,omitempty"`
	ParentID         string `json:"parentID"`
	Name             string `json:"name"`
	AncestorPath     string `json:"ancestorPath,omitempty"`
	SortOrder        int32  `json:"sortOrder"`
	MemberVisibility string `json:"memberVisibility,omitempty"`
	Version          int64  `json:"version,omitempty"`
}

// OrgMemberPayload represents a user-department edge in admin organization API payloads.
type OrgMemberPayload struct {
	DeptID    string `json:"deptID"`
	UserID    string `json:"userID"`
	IsLeader  bool   `json:"isLeader"`
	SortOrder int32  `json:"sortOrder"`
}

// AdminUserPayload represents a user row in admin organization snapshots and page queries.
type AdminUserPayload struct {
	UserID         string   `json:"userID"`
	Account        string   `json:"account"`
	Nickname       string   `json:"nickname"`
	EmployeeNo     string   `json:"employeeNo"`
	Email          string   `json:"email"`
	Phone          string   `json:"phone"`
	JobTitle       string   `json:"jobTitle"`
	Signature      string   `json:"signature"`
	PrimaryDeptIDs []string `json:"primaryDeptIDs"`
	InOrgDirectory bool     `json:"inOrgDirectory"`
	Status         int32    `json:"status"`
}

// OrgEmployeeRecordPayload represents an employee history record in admin responses.
type OrgEmployeeRecordPayload struct {
	RecordID         string   `json:"recordID"`
	OrgCode          string   `json:"orgCode,omitempty"`
	EmployeeNo       string   `json:"employeeNo"`
	UserID           string   `json:"userID"`
	Account          string   `json:"account"`
	Nickname         string   `json:"nickname"`
	JobTitle         string   `json:"jobTitle,omitempty"`
	DeptNames        []string `json:"deptNames,omitempty"`
	Status           int32    `json:"status"` // 1=active, 2=removed
	JoinedAtMs       int64    `json:"joinedAtMs"`
	RemovedAtMs      int64    `json:"removedAtMs,omitempty"`
	RemovedReason    string   `json:"removedReason,omitempty"`
	RemovedByAccount string   `json:"removedByAccount,omitempty"`
}

// AdminUserUpdateInput limits founder-side profile writes strictly to jobTitle.
// EmployeeNo is system-allocated on org entry and immutable; personal profile fields
// (nickname, email, phone, signature) are self-managed by users.
type AdminUserUpdateInput struct {
	UserID   string  `json:"userID"`
	JobTitle *string `json:"jobTitle,omitempty"`
}

// ApplyOrgSnapshotReq represents POST /admin/org/apply and /admin/org/commit input.
type ApplyOrgSnapshotReq struct {
	ExpectedVersion               *int64                 `json:"expectedVersion,omitempty"`
	OrgTreeMemberCounts           *bool                  `json:"orgTreeMemberCounts,omitempty"`
	CrossDepartmentProfileDetails *bool                  `json:"crossDepartmentProfileDetails,omitempty"`
	Departments                   []OrgDeptPayload       `json:"departments"`
	Members                       []OrgMemberPayload     `json:"members"`
	UserUpdates                   []AdminUserUpdateInput `json:"userUpdates,omitempty"`
	RemovalReasons                map[string]string      `json:"removalReasons,omitempty"`
	MemberVisibility              *string                `json:"memberVisibility,omitempty"`
}

// CommitOrgChangesReq is the compact delta payload accepted by POST /admin/org/commit.
type CommitOrgChangesReq = ApplyOrgSnapshotReq

// OrgSnapshotResp represents GET /admin/org/snapshot output.
type OrgSnapshotResp struct {
	OrgCode                       string                     `json:"orgCode"`
	TreeVersion                   int64                      `json:"treeVersion"`
	MemberVisibility              string                     `json:"memberVisibility"`
	CrossDepartmentProfileDetails bool                       `json:"crossDepartmentProfileDetails"`
	OrgTreeMemberCounts           bool                       `json:"orgTreeMemberCounts"`
	Departments                   []OrgDeptPayload           `json:"departments"`
	Members                       []OrgMemberPayload         `json:"members"`
	Users                         []AdminUserPayload         `json:"users"`
	EmployeeRecords               []OrgEmployeeRecordPayload `json:"employeeRecords"`
}

// ApplyOrgSnapshotResp represents POST /admin/org/apply output.
type ApplyOrgSnapshotResp struct {
	OrgCode                       string                     `json:"orgCode"`
	TreeVersion                   int64                      `json:"treeVersion"`
	MemberVisibility              string                     `json:"memberVisibility"`
	CrossDepartmentProfileDetails bool                       `json:"crossDepartmentProfileDetails"`
	OrgTreeMemberCounts           bool                       `json:"orgTreeMemberCounts"`
	Departments                   []OrgDeptPayload           `json:"departments"`
	Members                       []OrgMemberPayload         `json:"members"`
	Users                         []AdminUserPayload         `json:"users"`
	EmployeeRecords               []OrgEmployeeRecordPayload `json:"employeeRecords"`
	Notified                      bool                       `json:"notified"`
	UpdatedUsersCount             int                        `json:"updatedUsersCount"`
}

// CommitOrgChangesResp represents POST /admin/org/commit output.
type CommitOrgChangesResp struct {
	TreeVersion       int64             `json:"treeVersion"`
	Notified          bool              `json:"notified"`
	UpdatedUsersCount int               `json:"updatedUsersCount"`
	DepartmentIDs     map[string]string `json:"departmentIDs"`
}

// UpsertDepartmentReq represents POST /admin/org/upsert_department input.
type UpsertDepartmentReq struct {
	Path      string `json:"path"`
	SortOrder int32  `json:"sortOrder"`
}

// UpsertDepartmentResp represents POST /admin/org/upsert_department output.
type UpsertDepartmentResp struct {
	Departments []OrgDeptPayload `json:"departments"`
	TreeVersion int64            `json:"treeVersion"`
}

// OrgDepartmentCounts summarizes direct members and leaders for one department.
type OrgDepartmentCounts struct {
	DeptID  string `bson:"_id" json:"deptID"`
	Members int64  `bson:"members" json:"members"`
	Leaders int64  `bson:"leaders" json:"leaders"`
}

// OrgTreeMemberGroup summarizes unique users sharing the exact set of assigned departments.
type OrgTreeMemberGroup struct {
	DeptIDs []string `bson:"_id" json:"deptIDs"`
	Count   int64    `bson:"count" json:"count"`
}

// OrgOverviewCounts holds aggregated organization counters returned by OrgPageStore.
type OrgOverviewCounts struct {
	DepartmentCounts []OrgDepartmentCounts
	TreeMemberGroups []OrgTreeMemberGroup
	UserCount        int64
	OrgUserCount     int64
	RecordCount      int64
}

// OrgOverviewResp represents GET /admin/org/overview output.
type OrgOverviewResp struct {
	TreeVersion                   int64                 `json:"treeVersion"`
	OrgCode                       string                `json:"orgCode"`
	Departments                   []OrgDeptPayload      `json:"departments"`
	DepartmentCounts              []OrgDepartmentCounts `json:"departmentCounts"`
	TreeMemberGroups              []OrgTreeMemberGroup  `json:"treeMemberGroups"`
	UserCount                     int64                 `json:"userCount"`
	OrgUserCount                  int64                 `json:"orgUserCount"`
	RecordCount                   int64                 `json:"recordCount"`
	MemberVisibility              string                `json:"memberVisibility"`
	CrossDepartmentProfileDetails bool                  `json:"crossDepartmentProfileDetails"`
	OrgTreeMemberCounts           bool                  `json:"orgTreeMemberCounts"`
}

// OrgMembershipsResp represents GET /admin/org/memberships output.
type OrgMembershipsResp struct {
	TreeVersion int64              `json:"treeVersion"`
	Members     []OrgMemberPayload `json:"members"`
}

// OrgUserPageQuery represents POST /admin/org/users/query input.
type OrgUserPageQuery struct {
	Page                int64             `json:"page"`
	Search              string            `json:"search"`
	Scope               string            `json:"scope"`
	Department          string            `json:"department"`
	Include             []string          `json:"include"`
	Exclude             []string          `json:"exclude"`
	LeaderInclude       []string          `json:"leaderInclude"`
	LeaderExclude       []string          `json:"leaderExclude"`
	SearchDepartmentIDs []string          `json:"searchDepartmentIDs"`
	SearchDeptInclude   []string          `json:"searchDeptInclude"`
	SearchDeptExclude   []string          `json:"searchDeptExclude"`
	DraftTitles         map[string]string `json:"draftTitles"`
}

// OrgUserPageRow pairs a user payload with their department memberships.
type OrgUserPageRow struct {
	AdminUserPayload
	Memberships []OrgMemberPayload `json:"memberships"`
}

// OrgUsersQueryResp represents POST /admin/org/users/query output.
type OrgUsersQueryResp struct {
	Rows     []OrgUserPageRow `json:"rows"`
	Page     int64            `json:"page"`
	PageSize int64            `json:"pageSize"`
	Total    int64            `json:"total"`
}

// OrgEmployeeRecordsQuery represents GET /admin/org/employee_records query parameters.
type OrgEmployeeRecordsQuery struct {
	UserID string `json:"userID"`
	Status string `json:"status"`
	Search string `json:"search"`
	Page   int64  `json:"page"`
}

// OrgEmployeeRecordsResp represents GET /admin/org/employee_records output.
type OrgEmployeeRecordsResp struct {
	Rows     []OrgEmployeeRecordPayload `json:"rows"`
	Page     int64                      `json:"page"`
	PageSize int64                      `json:"pageSize"`
	Total    int64                      `json:"total"`
}

// OrgEmployeeUpdate captures active employee record field refreshes inside an OrgWritePlan.
type OrgEmployeeUpdate struct {
	Title       string
	Departments []string
}

// OrgUserWrite captures a single user's frozen mutations inside an OrgWritePlan.
type OrgUserWrite struct {
	UserID, Account, Nickname, EmployeeNo string
	Title                                 *string
	Departments, Tokens                   *[]string
	Create, Remove                        *model.OrgEmployeeRecord
	Refresh                               *OrgEmployeeUpdate
}

// OrgWritePlan freezes all allocated IDs and user/tree mutations prior to directory updates
// so standalone MongoDB deployments can recover cleanly from mid-apply crashes.
type OrgWritePlan struct {
	RequestKey              string
	Version                 int64
	Visibility              *string
	WorkDetails, TreeCounts *bool
	Replace                 bool
	Departments             []*model.OrgDepartment
	Members                 []*model.UserDepartmentMember
	Remap                   map[string]string
	Users                   []OrgUserWrite
}

func (p *OrgWritePlan) updatedUsers() int {
	if p == nil {
		return 0
	}
	n := 0
	for _, w := range p.Users {
		if w.Tokens != nil {
			n++
		}
	}
	return n
}

func orgRequestKey(req ApplyOrgSnapshotReq, compact bool) (string, error) {
	raw, err := json.Marshal(struct {
		Request ApplyOrgSnapshotReq
		Compact bool
	}{req, compact})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// EncodeOrgWritePlan gzip-compresses and JSON-encodes plan for `org_meta` WAL persistence.
func EncodeOrgWritePlan(p *OrgWritePlan) ([]byte, error) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if err := json.NewEncoder(w).Encode(p); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeOrgWritePlan gunzips and decodes an OrgWritePlan persisted in `org_meta`.
func DecodeOrgWritePlan(raw []byte) (*OrgWritePlan, error) {
	r, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var p OrgWritePlan
	if err := json.NewDecoder(r).Decode(&p); err != nil {
		return nil, err
	}
	return &p, nil
}
