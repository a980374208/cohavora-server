// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package org

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	goredis "github.com/redis/go-redis/v9"
)

type testOrgJournal struct {
	mu sync.Mutex
	p  *OrgWritePlan
}

func (j *testOrgJournal) Pending(context.Context) (*OrgWritePlan, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.p, nil
}
func (j *testOrgJournal) Save(_ context.Context, p *OrgWritePlan) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.p != nil {
		return fmt.Errorf("pending write")
	}
	j.p = p
	return nil
}
func (j *testOrgJournal) Finish(context.Context, string) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.p = nil
	return nil
}

type stubUserStore struct {
	mu               sync.Mutex
	users            map[string]*model.User
	fail             bool
	listAllCalls     int
	cursorCalls      int
	onAfterFirstPage func()
}

func (s *stubUserStore) Create(_ context.Context, users []*model.User) error {
	for _, u := range users {
		s.users[u.UserID] = u
	}
	return nil
}

func (s *stubUserStore) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	var out []*model.User
	for _, id := range userIDs {
		if u, ok := s.users[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func (s *stubUserStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, userIDs)
}

func (s *stubUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	for _, u := range s.users {
		if u.Account == account {
			return u, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubUserStore) FindByAccounts(_ context.Context, accounts []string) ([]*model.User, error) {
	var out []*model.User
	for _, acc := range accounts {
		for _, u := range s.users {
			if u.Account == acc {
				out = append(out, u)
			}
		}
	}
	return out, nil
}

func (s *stubUserStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return s.GetByAccount(ctx, identifier)
}

func (s *stubUserStore) SearchByPrefix(_ context.Context, _ string, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return s.ListAll(context.Background(), "", 0, 100)
}

func (s *stubUserStore) ListAll(_ context.Context, _ string, offset, limit int64) ([]*model.User, int64, error) {
	s.mu.Lock()
	s.listAllCalls++
	var out []*model.User
	for _, u := range s.users {
		out = append(out, u)
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Account < out[j].Account })
	total := int64(len(out))
	if offset >= total {
		return nil, total, nil
	}
	return out[offset:min(offset+limit, total)], total, nil
}

func (s *stubUserStore) ListAfterUserID(_ context.Context, afterUserID string, limit int64) ([]*model.User, error) {
	s.mu.Lock()
	s.cursorCalls++
	callNum := s.cursorCalls
	hook := s.onAfterFirstPage
	if limit <= 0 {
		limit = 2000
	}
	out := make([]*model.User, 0, len(s.users))
	for _, u := range s.users {
		if u != nil && (afterUserID == "" || u.UserID > afterUserID) {
			out = append(out, u)
		}
	}
	s.mu.Unlock()

	sort.Slice(out, func(i, j int) bool { return out[i].UserID < out[j].UserID })
	if int64(len(out)) > limit {
		out = out[:limit]
	}
	if callNum == 1 && hook != nil {
		hook()
	}
	return out, nil
}

func (s *stubUserStore) UpdateProfile(_ context.Context, userID, _ string, update map[string]any) error {
	if s.fail {
		s.fail = false
		return fmt.Errorf("profile store unavailable")
	}
	u, ok := s.users[userID]
	if !ok {
		return errs.ErrRecordNotFound
	}
	if v, ok := update["primary_dept_ids"].([]string); ok {
		u.PrimaryDeptIDs = v
	}
	if v, ok := update["employee_no"].(string); ok {
		u.EmployeeNo = v
	}
	if v, ok := update["job_title"].(string); ok {
		u.JobTitle = v
	}
	if v, ok := update["search_tokens"].([]string); ok {
		u.SearchTokens = v
	}
	return nil
}

func (s *stubUserStore) UpdatePassword(_ context.Context, _, _, _ string) (int64, error) { return 1, nil }
func (s *stubUserStore) IncrementAuthEpoch(_ context.Context, _, _ string) (int64, error) {
	return 1, nil
}
func (s *stubUserStore) UpdateStatusAndBumpEpoch(_ context.Context, _, _ string, _ int32) (int64, error) {
	return 1, nil
}
func (s *stubUserStore) NextUserID(_ context.Context) (string, error) { return "00000001", nil }

type stubContactDB struct {
	mu                            sync.Mutex
	orgTreeMemberCounts           bool
	crossDepartmentProfileDetails *bool
	depts                         []*model.OrgDepartment
	members                       []*model.UserDepartmentMember
	empRecords                    []*model.OrgEmployeeRecord
	version                       int64
	orgCode                       string
	memberVisibility              string
	deptSeq                       int64
	empSeq                        int64
	bumpCalls                     int
	replaceCalls                  int
	ensureOrgCodeCalls            int
	allocateDeptCodeCalls         int
	allocateEmpNoCalls            int
	readFullOrg                   bool
}

func cloneOrgDept(d *model.OrgDepartment) *model.OrgDepartment {
	if d == nil {
		return nil
	}
	cp := *d
	return &cp
}

func cloneDeptMember(m *model.UserDepartmentMember) *model.UserDepartmentMember {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

func cloneEmployeeRecord(rec *model.OrgEmployeeRecord) *model.OrgEmployeeRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	cp.DeptNames = append([]string(nil), rec.DeptNames...)
	return &cp
}

func (s *stubContactDB) ListDepartments(_ context.Context) ([]*model.OrgDepartment, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*model.OrgDepartment, len(s.depts))
	for i, d := range s.depts {
		out[i] = cloneOrgDept(d)
	}
	return out, s.version, nil
}

func (s *stubContactDB) GetDepartment(_ context.Context, deptID string) (*model.OrgDepartment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.depts {
		if d.DeptID == deptID {
			return cloneOrgDept(d), nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubContactDB) upsertDepartmentLocked(dept *model.OrgDepartment) {
	cp := cloneOrgDept(dept)
	for i, d := range s.depts {
		if d.DeptID == cp.DeptID {
			s.depts[i] = cp
			return
		}
	}
	s.depts = append(s.depts, cp)
}

func (s *stubContactDB) UpsertDepartment(_ context.Context, dept *model.OrgDepartment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.upsertDepartmentLocked(dept)
	return nil
}

func (s *stubContactDB) EnsureDepartmentPath(_ context.Context, slashPath string) ([]*model.OrgDepartment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rawSegments := strings.Split(strings.TrimSpace(slashPath), "/")
	var segments []string
	for _, seg := range rawSegments {
		if trimmed := strings.TrimSpace(seg); trimmed != "" {
			segments = append(segments, trimmed)
		}
	}
	if len(segments) == 0 {
		return nil, nil
	}
	s.ensureOrgCodeLocked()
	parentID := ""
	ancestorPath := "/"
	out := make([]*model.OrgDepartment, 0, len(segments))
	for _, name := range segments {
		var existing *model.OrgDepartment
		for _, d := range s.depts {
			if d.ParentID == parentID && d.Name == name {
				existing = d
				break
			}
		}
		if existing != nil {
			out = append(out, cloneOrgDept(existing))
			parentID = existing.DeptID
			ancestorPath = ancestorPath + existing.DeptID + "/"
			continue
		}
		code := s.allocateDeptCodeLocked()
		deptID := fmt.Sprintf("dept_%s_%s", code, name)
		dept := &model.OrgDepartment{
			DeptID:       deptID,
			DeptCode:     code,
			ParentID:     parentID,
			Name:         name,
			AncestorPath: ancestorPath,
			Version:      s.version + 1,
			UpdatedAt:    1,
		}
		s.upsertDepartmentLocked(dept)
		out = append(out, cloneOrgDept(dept))
		parentID = deptID
		ancestorPath = ancestorPath + deptID + "/"
	}
	return out, nil
}

func (s *stubContactDB) SetUserDepartments(_ context.Context, _ string, _ []string, _ bool) error {
	return nil
}

func (s *stubContactDB) ListDepartmentMembers(_ context.Context, deptID string, _, _ int64) ([]*model.UserDepartmentMember, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.UserDepartmentMember
	for _, m := range s.members {
		if m.DeptID == deptID {
			out = append(out, cloneDeptMember(m))
		}
	}
	return out, int64(len(out)), nil
}

func (s *stubContactDB) ListAllDepartmentMembers(_ context.Context) ([]*model.UserDepartmentMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readFullOrg = true
	out := make([]*model.UserDepartmentMember, len(s.members))
	for i, m := range s.members {
		out[i] = cloneDeptMember(m)
	}
	return out, nil
}

func (s *stubContactDB) ListUserDepartments(_ context.Context, userID string) ([]*model.UserDepartmentMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.UserDepartmentMember
	for _, m := range s.members {
		if m.UserID == userID {
			out = append(out, cloneDeptMember(m))
		}
	}
	return out, nil
}

func (s *stubContactDB) ListUsersDepartments(_ context.Context, userIDs []string) (map[string][]*model.UserDepartmentMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := make(map[string]struct{}, len(userIDs))
	for _, id := range userIDs {
		set[id] = struct{}{}
	}
	out := make(map[string][]*model.UserDepartmentMember, len(userIDs))
	for _, m := range s.members {
		if _, ok := set[m.UserID]; ok {
			out[m.UserID] = append(out[m.UserID], cloneDeptMember(m))
		}
	}
	return out, nil
}

func (s *stubContactDB) ReplaceOrgSnapshot(_ context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, minVersion int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replaceCalls++
	if s.version == minVersion {
		return minVersion, nil
	}
	if s.version > minVersion {
		return 0, fmt.Errorf("replace org snapshot: %w", repo.ErrOrgWriteSuperseded)
	}
	clonedDepts := make([]*model.OrgDepartment, len(depts))
	for i, d := range depts {
		cp := cloneOrgDept(d)
		if cp != nil {
			cp.Version = minVersion
			cp.UpdatedAt = minVersion
		}
		clonedDepts[i] = cp
	}
	clonedMembers := make([]*model.UserDepartmentMember, len(members))
	for i, m := range members {
		clonedMembers[i] = cloneDeptMember(m)
	}
	s.depts = clonedDepts
	s.members = clonedMembers
	s.version = minVersion
	return minVersion, nil
}

func (s *stubContactDB) BumpOrgTreeVersion(_ context.Context, minVersion int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bumpCalls++
	if minVersion > s.version {
		s.version = minVersion
	} else {
		s.version++
	}
	return s.version, nil
}

func (s *stubContactDB) GetOrgTreeMemberCounts(_ context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.orgTreeMemberCounts, nil
}

func (s *stubContactDB) SetOrgTreeMemberCounts(_ context.Context, show bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orgTreeMemberCounts = show
	return nil
}

func (s *stubContactDB) GetCrossDepartmentProfileDetails(_ context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.crossDepartmentProfileDetails == nil || *s.crossDepartmentProfileDetails, nil
}

func (s *stubContactDB) SetCrossDepartmentProfileDetails(_ context.Context, show bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := show
	s.crossDepartmentProfileDetails = &v
	return nil
}

func (s *stubContactDB) GetOrgMemberVisibility(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return model.NormalizeOrgMemberVisibility(s.memberVisibility), nil
}

func (s *stubContactDB) SetOrgMemberVisibility(_ context.Context, visibility string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.memberVisibility = model.NormalizeOrgMemberVisibility(visibility)
	return nil
}

func (s *stubContactDB) GetOrgCode(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.orgCode, nil
}

func (s *stubContactDB) ensureOrgCodeLocked() string {
	s.ensureOrgCodeCalls++
	if s.orgCode == "" {
		s.orgCode = "O00001"
	}
	return s.orgCode
}

func (s *stubContactDB) EnsureOrgCode(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureOrgCodeLocked(), nil
}

func (s *stubContactDB) allocateDeptCodeLocked() string {
	s.allocateDeptCodeCalls++
	s.deptSeq++
	return fmt.Sprintf("D%05d", s.deptSeq)
}

func (s *stubContactDB) AllocateDeptCode(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.allocateDeptCodeLocked(), nil
}

func (s *stubContactDB) AllocateEmployeeNo(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.allocateEmpNoCalls++
	s.empSeq++
	return fmt.Sprintf("E%05d", s.empSeq), nil
}

func (s *stubContactDB) CreateEmployeeRecord(_ context.Context, rec *model.OrgEmployeeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, old := range s.empRecords {
		if rec.RecordID != "" && rec.RecordID == old.RecordID {
			return nil
		}
	}
	cp := cloneEmployeeRecord(rec)
	if cp.RecordID == "" {
		cp.RecordID = fmt.Sprintf("rec_%d", len(s.empRecords)+1)
	}
	s.empRecords = append(s.empRecords, cp)
	return nil
}

func (s *stubContactDB) UpdateActiveEmployeeRecord(_ context.Context, userID, nickname, jobTitle string, deptNames []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rec := range s.empRecords {
		if rec.UserID == userID && rec.Status == model.OrgEmployeeStatusActive {
			if nickname != "" {
				rec.Nickname = nickname
			}
			rec.JobTitle = jobTitle
			rec.DeptNames = append([]string(nil), deptNames...)
		}
	}
	return nil
}

func (s *stubContactDB) MarkEmployeeRecordRemoved(_ context.Context, userID string, removedAt int64, reason, removedByUserID, removedByAccount string, lastDeptNames []string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var count int64
	for _, rec := range s.empRecords {
		if rec.UserID == userID && rec.Status == model.OrgEmployeeStatusActive {
			rec.Status = model.OrgEmployeeStatusRemoved
			rec.RemovedAt = removedAt
			rec.RemovedReason = reason
			rec.RemovedByUserID = removedByUserID
			rec.RemovedByAccount = removedByAccount
			if len(lastDeptNames) > 0 {
				rec.DeptNames = append([]string(nil), lastDeptNames...)
			}
			count++
		}
	}
	return count, nil
}

func (s *stubContactDB) ListUserEmployeeRecords(_ context.Context, userID string) ([]*model.OrgEmployeeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.OrgEmployeeRecord
	for i := len(s.empRecords) - 1; i >= 0; i-- {
		if s.empRecords[i].UserID == userID {
			out = append(out, cloneEmployeeRecord(s.empRecords[i]))
		}
	}
	return out, nil
}

func (s *stubContactDB) ListAllEmployeeRecords(_ context.Context) ([]*model.OrgEmployeeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readFullOrg = true
	out := make([]*model.OrgEmployeeRecord, 0, len(s.empRecords))
	for i := len(s.empRecords) - 1; i >= 0; i-- {
		out = append(out, cloneEmployeeRecord(s.empRecords[i]))
	}
	return out, nil
}

func (s *stubContactDB) ListRelations(_ context.Context, _ string, _ int64) ([]*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubContactDB) GetRelation(_ context.Context, _, _ string) (*model.ContactRelation, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubContactDB) UpsertRelation(_ context.Context, _ *model.ContactRelation) error { return nil }
func (s *stubContactDB) EnsurePersonalContact(_ context.Context, _, _ string) (*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubContactDB) RemoveRelation(_ context.Context, _, _ string) error    { return nil }
func (s *stubContactDB) IsBlocked(_ context.Context, _, _ string) (bool, error) { return false, nil }
func (s *stubContactDB) FindUsersBlockingViewer(_ context.Context, _ []string, _ string) (map[string]bool, error) {
	return map[string]bool{}, nil
}
func (s *stubContactDB) ListGroups(_ context.Context, _ string) ([]*model.ContactGroup, error) {
	return nil, nil
}
func (s *stubContactDB) UpsertGroup(_ context.Context, _ *model.ContactGroup) error { return nil }
func (s *stubContactDB) DeleteGroup(_ context.Context, _, _ string) error           { return nil }
func (s *stubContactDB) CreateRequest(_ context.Context, _ *model.ContactRequest) error {
	return nil
}
func (s *stubContactDB) GetRequest(_ context.Context, _ string) (*model.ContactRequest, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubContactDB) FindPendingRequest(_ context.Context, _, _ string) (*model.ContactRequest, error) {
	return nil, nil
}
func (s *stubContactDB) UpdateRequestStatus(_ context.Context, _ string, _, _ int32, _ int64) (bool, error) {
	return false, nil
}
func (s *stubContactDB) ListRequests(_ context.Context, _ string, _ int64) ([]*model.ContactRequest, error) {
	return nil, nil
}

type fakeOrgPageStore struct {
	contacts *stubContactDB
	users    *stubUserStore
}

func (f *fakeOrgPageStore) GetOverviewCounts(_ context.Context, deptIDs []string) (*OrgOverviewCounts, error) {
	deptSet := make(map[string]struct{}, len(deptIDs))
	for _, id := range deptIDs {
		deptSet[id] = struct{}{}
	}
	byDept := make(map[string]*OrgDepartmentCounts)
	byUser := make(map[string][]string)
	for _, m := range f.contacts.members {
		if _, ok := deptSet[m.DeptID]; !ok {
			continue
		}
		c := byDept[m.DeptID]
		if c == nil {
			c = &OrgDepartmentCounts{DeptID: m.DeptID}
			byDept[m.DeptID] = c
		}
		c.Members++
		if m.IsLeader {
			c.Leaders++
		}
		byUser[m.UserID] = append(byUser[m.UserID], m.DeptID)
	}
	direct := make([]OrgDepartmentCounts, 0, len(byDept))
	for _, c := range byDept {
		direct = append(direct, *c)
	}
	groupCounts := make(map[string]OrgTreeMemberGroup)
	for _, dids := range byUser {
		sort.Strings(dids)
		key := strings.Join(dids, ",")
		g := groupCounts[key]
		g.DeptIDs = dids
		g.Count++
		groupCounts[key] = g
	}
	groups := make([]OrgTreeMemberGroup, 0, len(groupCounts))
	for _, g := range groupCounts {
		groups = append(groups, g)
	}
	var activeUsers, activeOrgUsers int64
	for uid, u := range f.users.users {
		if u.Status != model.UserStatusDisabled {
			activeUsers++
			if len(byUser[uid]) > 0 {
				activeOrgUsers++
			}
		}
	}
	return &OrgOverviewCounts{
		DepartmentCounts: direct,
		TreeMemberGroups: groups,
		UserCount:        activeUsers,
		OrgUserCount:     activeOrgUsers,
		RecordCount:      int64(len(f.contacts.empRecords)),
	}, nil
}

func (f *fakeOrgPageStore) QueryUsers(_ context.Context, req *OrgUserPageQuery) (*OrgUsersQueryResp, error) {
	page := req.Page
	if page <= 0 {
		page = 1
	}
	var rows []OrgUserPageRow
	for _, u := range f.users.users {
		if u.Status == model.UserStatusDisabled {
			continue
		}
		if req.Search != "" && !strings.Contains(strings.ToLower(u.Nickname), strings.ToLower(req.Search)) {
			continue
		}
		rows = append(rows, OrgUserPageRow{
			AdminUserPayload: AdminUserPayload{
				UserID: u.UserID, Account: u.Account, Nickname: u.Nickname, EmployeeNo: u.EmployeeNo,
				PrimaryDeptIDs: u.PrimaryDeptIDs, InOrgDirectory: len(u.PrimaryDeptIDs) > 0, Status: u.Status,
			},
		})
	}
	return &OrgUsersQueryResp{Rows: rows, Page: page, PageSize: OrgPageSize, Total: int64(len(rows))}, nil
}

func (f *fakeOrgPageStore) QueryEmployeeRecords(_ context.Context, req *OrgEmployeeRecordsQuery) (*OrgEmployeeRecordsResp, error) {
	page := req.Page
	if page <= 0 {
		page = 1
	}
	var rows []OrgEmployeeRecordPayload
	for _, r := range f.contacts.empRecords {
		if req.UserID != "" && r.UserID != req.UserID {
			continue
		}
		if req.Status == "active" && r.Status != model.OrgEmployeeStatusActive {
			continue
		}
		if req.Status == "removed" && r.Status != model.OrgEmployeeStatusRemoved {
			continue
		}
		rows = append(rows, OrgEmployeeRecordPayload{
			RecordID: r.RecordID, OrgCode: r.OrgCode, EmployeeNo: r.EmployeeNo, UserID: r.UserID,
			Account: r.Account, Nickname: r.Nickname, JobTitle: r.JobTitle, DeptNames: r.DeptNames,
			Status: r.Status, JoinedAtMs: r.JoinedAt, RemovedAtMs: r.RemovedAt, RemovedReason: r.RemovedReason,
		})
	}
	return &OrgEmployeeRecordsResp{Rows: rows, Page: page, PageSize: OrgPageSize, Total: int64(len(rows))}, nil
}

type stubOrgRedisErr string

func (e stubOrgRedisErr) Error() string { return string(e) }
func (stubOrgRedisErr) RedisError()     {}

type stubOrgRedis struct {
	goredis.UniversalClient
	mu        sync.Mutex
	kv        map[string]string
	ttls      map[string]time.Duration
	published []string
}

func (s *stubOrgRedis) Publish(_ context.Context, channel string, message any) *goredis.IntCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if channel == events.OrgBroadcastPubSubChannel() {
		switch v := message.(type) {
		case []byte:
			s.published = append(s.published, string(v))
		case string:
			s.published = append(s.published, v)
		}
	}
	return goredis.NewIntResult(1, nil)
}

func (s *stubOrgRedis) SetNX(_ context.Context, key string, value any, expiration time.Duration) *goredis.BoolCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kv == nil {
		s.kv = make(map[string]string)
		s.ttls = make(map[string]time.Duration)
	}
	if _, exists := s.kv[key]; exists {
		return goredis.NewBoolResult(false, nil)
	}
	s.kv[key] = fmt.Sprint(value)
	s.ttls[key] = expiration
	return goredis.NewBoolResult(true, nil)
}

func (s *stubOrgRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kv == nil {
		return goredis.NewStringResult("", goredis.Nil)
	}
	v, ok := s.kv[key]
	if !ok {
		return goredis.NewStringResult("", goredis.Nil)
	}
	return goredis.NewStringResult(v, nil)
}

func (s *stubOrgRedis) EvalSha(_ context.Context, _ string, _ []string, _ ...any) *goredis.Cmd {
	return goredis.NewCmdResult(nil, stubOrgRedisErr("NOSCRIPT No matching script"))
}

func (s *stubOrgRedis) Eval(_ context.Context, script string, keys []string, args ...any) *goredis.Cmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(keys) != 1 || len(args) < 1 || s.kv == nil {
		return goredis.NewCmdResult(int64(0), nil)
	}
	cur, ok := s.kv[keys[0]]
	if !ok || cur != fmt.Sprint(args[0]) {
		return goredis.NewCmdResult(int64(0), nil)
	}
	if strings.Contains(script, "PEXPIRE") && len(args) >= 2 {
		ms, _ := strconv.ParseInt(fmt.Sprint(args[1]), 10, 64)
		s.ttls[keys[0]] = time.Duration(ms) * time.Millisecond
		return goredis.NewCmdResult(int64(1), nil)
	}
	delete(s.kv, keys[0])
	delete(s.ttls, keys[0])
	return goredis.NewCmdResult(int64(1), nil)
}

func TestGetOrgSnapshotReadOnlyGuarantee(t *testing.T) {
	contacts := &stubContactDB{
		version: 7,
		depts: []*model.OrgDepartment{
			{DeptID: "d1", ParentID: "", Name: "Eng", AncestorPath: "/", Version: 7}, // intentionally missing DeptCode
		},
		members: []*model.UserDepartmentMember{
			{DeptID: "d1", UserID: "u1"},
		},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"u1": {UserID: "u1", Account: "10000", Nickname: "Alice"}, // intentionally missing EmployeeNo
		},
	}
	svc, err := New(Dependencies{
		Users:    users,
		Contacts: contacts,
		Journal:  &testOrgJournal{},
	})
	if err != nil {
		t.Fatal(err)
	}

	snap, err := svc.GetOrgSnapshot(context.Background())
	if err != nil {
		t.Fatalf("GetOrgSnapshot failed: %v", err)
	}
	if snap.OrgCode != "" || snap.Departments[0].DeptCode != "" || snap.Users[0].EmployeeNo != "" {
		t.Fatalf("GetOrgSnapshot mutated or backfilled codes: %+v", snap)
	}
	if contacts.ensureOrgCodeCalls != 0 || contacts.allocateDeptCodeCalls != 0 || contacts.allocateEmpNoCalls != 0 ||
		contacts.bumpCalls != 0 || contacts.replaceCalls != 0 || len(contacts.empRecords) != 0 {
		t.Fatalf("GetOrgSnapshot invoked mutating storage methods: ensureOrg=%d allocDept=%d allocEmp=%d bump=%d replace=%d recs=%d",
			contacts.ensureOrgCodeCalls, contacts.allocateDeptCodeCalls, contacts.allocateEmpNoCalls,
			contacts.bumpCalls, contacts.replaceCalls, len(contacts.empRecords))
	}
}

func TestApplyAndCommitOrgChangesLifecycleAndConflict409(t *testing.T) {
	ctx := context.Background()
	founder := &model.User{UserID: "u-founder", Account: "10000", Nickname: "Founder"}
	normal := &model.User{UserID: "u-normal", Account: "10001", Nickname: "Normal", Email: "normal@example.com", Signature: "hello"}
	users := &stubUserStore{users: map[string]*model.User{
		founder.UserID: founder,
		normal.UserID:  normal,
	}}
	contacts := &stubContactDB{}
	rdb := &stubOrgRedis{}
	svc, err := New(Dependencies{
		Users:     users,
		Contacts:  contacts,
		EventHub:  events.NewHub(rdb),
		PageStore: &fakeOrgPageStore{contacts: contacts, users: users},
		Journal:   &testOrgJournal{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Apply multi-level org snapshot: auto-assigns O00001, D00001/D00002, E00001; updates jobTitle.
	title := "架构师"
	applied, err := svc.ApplyOrgSnapshot(ctx, founder.UserID, founder.Account, &ApplyOrgSnapshotReq{
		Departments: []OrgDeptPayload{
			{DeptID: "tmp_1", ParentID: "", Name: "总部", SortOrder: 1},
			{DeptID: "tmp_2", ParentID: "tmp_1", Name: "研发部", SortOrder: 2},
		},
		Members: []OrgMemberPayload{
			{DeptID: "tmp_2", UserID: normal.UserID, IsLeader: true, SortOrder: 0},
		},
		UserUpdates: []AdminUserUpdateInput{
			{UserID: normal.UserID, JobTitle: &title},
		},
	})
	if err != nil {
		t.Fatalf("ApplyOrgSnapshot failed: %v", err)
	}
	if applied.OrgCode != "O00001" || len(applied.Departments) != 2 || !applied.Notified ||
		applied.Departments[0].DeptCode != "D00001" || applied.Departments[1].DeptCode != "D00002" {
		t.Fatalf("unexpected applied snapshot: %+v", applied)
	}
	if normal.EmployeeNo != "E00001" || normal.JobTitle != "架构师" || len(normal.PrimaryDeptIDs) != 1 {
		t.Fatalf("expected employeeNo E00001 & jobTitle updated, got %+v", normal)
	}
	dept1ID := applied.Departments[0].DeptID
	dept2ID := applied.Departments[1].DeptID

	// 2. Stale ExpectedVersion returns repo.ErrOrgWriteSuperseded (maps to 409 Conflict).
	staleVer := applied.TreeVersion - 1
	_, err = svc.ApplyOrgSnapshot(ctx, founder.UserID, founder.Account, &ApplyOrgSnapshotReq{
		ExpectedVersion: &staleVer,
		Departments:     applied.Departments,
		Members:         applied.Members,
	})
	if !errors.Is(err, repo.ErrOrgWriteSuperseded) {
		t.Fatalf("expected repo.ErrOrgWriteSuperseded on stale ApplyOrgSnapshot, got %v", err)
	}
	_, err = svc.CommitOrgChanges(ctx, founder.UserID, founder.Account, &CommitOrgChangesReq{
		ExpectedVersion: &staleVer,
		Departments:     applied.Departments,
		Members:         applied.Members,
	})
	if !errors.Is(err, repo.ErrOrgWriteSuperseded) {
		t.Fatalf("expected repo.ErrOrgWriteSuperseded on stale CommitOrgChanges, got %v", err)
	}

	// 3. Compact settings-only commit updates orgTreeMemberCounts without reading full org.
	contacts.readFullOrg = false
	showCounts := true
	curVer := applied.TreeVersion
	settingsCommit, err := svc.CommitOrgChanges(ctx, founder.UserID, founder.Account, &CommitOrgChangesReq{
		ExpectedVersion:     &curVer,
		OrgTreeMemberCounts: &showCounts,
	})
	if err != nil || !contacts.orgTreeMemberCounts || settingsCommit.TreeVersion <= curVer || contacts.readFullOrg {
		t.Fatalf("settings-only commit failed or read full org: resp=%+v readFull=%v err=%v", settingsCommit, contacts.readFullOrg, err)
	}

	// 4. Remove u-normal with reason + add u-founder, then re-add u-normal: never reuses E00001!
	curVer = settingsCommit.TreeVersion
	removedCommit, err := svc.CommitOrgChanges(ctx, founder.UserID, founder.Account, &CommitOrgChangesReq{
		ExpectedVersion: &curVer,
		Departments: []OrgDeptPayload{
			{DeptID: dept1ID, ParentID: "", Name: "总部", SortOrder: 1},
			{DeptID: dept2ID, ParentID: dept1ID, Name: "研发部", SortOrder: 2},
		},
		Members: []OrgMemberPayload{
			{DeptID: dept2ID, UserID: founder.UserID, IsLeader: true},
		},
		RemovalReasons: map[string]string{
			normal.UserID: "项目调岗离组",
		},
	})
	if err != nil || founder.EmployeeNo != "E00002" || len(normal.PrimaryDeptIDs) != 0 || normal.EmployeeNo != "E00001" {
		t.Fatalf("remove+add commit failed: err=%v founder=%+v normal=%+v", err, founder, normal)
	}

	curVer = removedCommit.TreeVersion
	rejoinCommit, err := svc.CommitOrgChanges(ctx, founder.UserID, founder.Account, &CommitOrgChangesReq{
		ExpectedVersion: &curVer,
		Departments: []OrgDeptPayload{
			{DeptID: dept1ID, ParentID: "", Name: "总部", SortOrder: 1},
			{DeptID: dept2ID, ParentID: dept1ID, Name: "研发部", SortOrder: 2},
		},
		Members: []OrgMemberPayload{
			{DeptID: dept2ID, UserID: founder.UserID, IsLeader: true},
			{DeptID: dept2ID, UserID: normal.UserID, IsLeader: false},
		},
	})
	if err != nil || normal.EmployeeNo != "E00003" || founder.EmployeeNo != "E00002" {
		t.Fatalf("rejoin commit failed: err=%v normal=%q founder=%q resp=%+v", err, normal.EmployeeNo, founder.EmployeeNo, rejoinCommit)
	}

	// 5. Cyclic hierarchy rejected.
	if _, _, _, err := NormalizeOrgSnapshotInput([]OrgDeptPayload{
		{DeptID: "d1", ParentID: "d2", Name: "A"},
		{DeptID: "d2", ParentID: "d1", Name: "B"},
	}, nil, 100); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected cyclic hierarchy rejection, got %v", err)
	}

	// 6. Overview, Memberships, QueryUsers, EmployeeRecords return consistent state.
	overview, err := svc.GetOrgOverview(ctx)
	if err != nil || overview.OrgCode != "O00001" || overview.OrgUserCount != 2 || overview.RecordCount != 3 {
		t.Fatalf("unexpected overview: %+v err=%v", overview, err)
	}
	memResp, err := svc.GetOrgMemberships(ctx, 0)
	if err != nil || len(memResp.Members) != 2 || memResp.TreeVersion != rejoinCommit.TreeVersion {
		t.Fatalf("unexpected memberships: %+v err=%v", memResp, err)
	}
	uPage, err := svc.QueryOrgUsers(ctx, &OrgUserPageQuery{Page: 1, Search: "Normal"})
	if err != nil || uPage.Total != 1 || len(uPage.Rows) != 1 || uPage.Rows[0].EmployeeNo != "E00003" {
		t.Fatalf("unexpected QueryOrgUsers: %+v err=%v", uPage, err)
	}
	recPage, err := svc.GetOrgEmployeeRecords(ctx, 1)
	if err != nil || recPage.Total != 3 || len(recPage.Rows) != 3 {
		t.Fatalf("unexpected GetOrgEmployeeRecords: %+v err=%v", recPage, err)
	}
}

func TestUpsertDepartmentInitializesOrgCodeAndPublishesEvent(t *testing.T) {
	ctx := context.Background()
	contacts := &stubContactDB{}
	users := &stubUserStore{users: map[string]*model.User{
		"founder": {UserID: "founder", Account: "founder", Nickname: "Founder"},
	}}
	rdb := &stubOrgRedis{}
	svc, err := New(Dependencies{
		Users:     users,
		Contacts:  contacts,
		EventHub:  events.NewHub(rdb),
		PageStore: &fakeOrgPageStore{contacts: contacts, users: users},
		Journal:   &testOrgJournal{},
	})
	if err != nil {
		t.Fatal(err)
	}

	resp, err := svc.UpsertDepartment(ctx, &UpsertDepartmentReq{
		Path:      "研发中心/基础平台组",
		SortOrder: 5,
	})
	if err != nil {
		t.Fatalf("UpsertDepartment failed: %v", err)
	}
	if len(resp.Departments) != 2 || resp.Departments[1].SortOrder != 5 || resp.TreeVersion <= 0 {
		t.Fatalf("unexpected UpsertDepartment resp: %+v", resp)
	}
	if len(rdb.published) != 1 {
		t.Fatalf("expected 1 org.tree_updated broadcast, got %d", len(rdb.published))
	}

	snap, err := svc.GetOrgSnapshot(ctx)
	if err != nil || snap.OrgCode != "O00001" || len(snap.Departments) != 2 {
		t.Fatalf("expected initialized orgCode O00001 and 2 depts in snapshot, got %+v err=%v", snap, err)
	}
}

func TestWALCrashRecoveryAndSupersededDiscard(t *testing.T) {
	ctx := context.Background()
	founder := &model.User{UserID: "founder", Account: "owner", Nickname: "Owner"}
	users := &stubUserStore{users: map[string]*model.User{"founder": founder}, fail: true}
	contacts := &stubContactDB{version: 5}
	journal := &testOrgJournal{}

	svc, err := New(Dependencies{
		Users:    users,
		Contacts: contacts,
		Journal:  journal,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Mid-write profile failure leaves pending WAL plan in journal with DB version unchanged at 5.
	ver5 := int64(5)
	_, err = svc.CommitOrgChanges(ctx, founder.UserID, founder.Account, &CommitOrgChangesReq{
		ExpectedVersion: &ver5,
		Departments:     []OrgDeptPayload{{DeptID: "tmp_d", Name: "team"}},
		Members:         []OrgMemberPayload{{DeptID: "tmp_d", UserID: "founder"}},
	})
	if err == nil || journal.p == nil || contacts.version != 5 || len(contacts.empRecords) != 1 || founder.EmployeeNo != "" {
		t.Fatalf("unexpected pre-crash state: err=%v journal=%+v ver=%d empRecs=%d empNo=%q",
			err, journal.p, contacts.version, len(contacts.empRecords), founder.EmployeeNo)
	}

	// Simulate process restart by round-tripping journal plan through gzip codec and constructing fresh service.
	encoded, err := EncodeOrgWritePlan(journal.p)
	if err != nil {
		t.Fatalf("EncodeOrgWritePlan failed: %v", err)
	}
	decoded, err := DecodeOrgWritePlan(encoded)
	if err != nil {
		t.Fatalf("DecodeOrgWritePlan failed: %v", err)
	}
	if !reflect.DeepEqual(decoded, journal.p) {
		t.Fatalf("WAL gzip codec round-trip mismatch:\ngot:  %+v\nwant: %+v", decoded, journal.p)
	}
	journal.p = decoded

	rdb := &stubOrgRedis{}
	restartedSvc, err := New(Dependencies{
		Users:    users,
		Contacts: contacts,
		EventHub: events.NewHub(rdb),
		Journal:  journal,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 2. Read operation (GetOrgMemberships) settles pending WAL write automatically!
	memResp, err := restartedSvc.GetOrgMemberships(ctx, 0)
	if err != nil {
		t.Fatalf("GetOrgMemberships recovery failed: %v", err)
	}
	if journal.p != nil || len(memResp.Members) != 1 || memResp.Members[0].UserID != "founder" ||
		memResp.TreeVersion <= 5 || founder.EmployeeNo != "E00001" || len(contacts.empRecords) != 1 {
		t.Fatalf("memberships read did not recover pending write cleanly: resp=%+v empNo=%q recs=%d journal=%+v",
			memResp, founder.EmployeeNo, len(contacts.empRecords), journal.p)
	}
	if len(rdb.published) != 1 {
		t.Fatalf("expected Resume via read to publish org.tree_updated, got %d", len(rdb.published))
	}

	// 3. Stale/superseded pending WAL plan is cleanly discarded by ResumeOrgWrite without mutating state.
	vis := model.OrgMemberVisibilityOwnDept
	staleTokens := []string{"stale"}
	contacts.version = 10
	founder2 := &model.User{UserID: "founder2", Account: "owner2", Nickname: "NewName", SearchTokens: []string{"new-tok"}}
	users.users["founder2"] = founder2
	journal.p = &OrgWritePlan{
		RequestKey: "stale_key",
		Version:    5,
		Visibility: &vis,
		Replace:    true,
		Users: []OrgUserWrite{
			{UserID: "founder2", Account: "owner2", EmployeeNo: "E99999", Tokens: &staleTokens},
		},
	}
	applied, _, err := restartedSvc.ResumeOrgWrite(ctx)
	if err != nil || applied || journal.p != nil || founder2.EmployeeNo != "" || contacts.memberVisibility != "" {
		t.Fatalf("superseded plan not discarded cleanly: applied=%v err=%v journal=%+v empNo=%q vis=%q",
			applied, err, journal.p, founder2.EmployeeNo, contacts.memberVisibility)
	}

	// 4. Already-committed plan (currentVersion == plan.Version) finishes journal without overwriting newer user fields.
	oldTokens := []string{"old-tok"}
	journal.p = &OrgWritePlan{
		RequestKey: "k10",
		Version:    10,
		Users: []OrgUserWrite{
			{UserID: "founder2", Account: "owner2", Nickname: "OldName", EmployeeNo: "E00001", Tokens: &oldTokens},
		},
	}
	applied, resumedVer, err := restartedSvc.ResumeOrgWrite(ctx)
	if err != nil || !applied || resumedVer != 10 || journal.p != nil {
		t.Fatalf("expected clean finish for already-committed plan: applied=%v ver=%d err=%v journal=%+v",
			applied, resumedVer, err, journal.p)
	}
	if founder2.Nickname != "NewName" || !reflect.DeepEqual(founder2.SearchTokens, []string{"new-tok"}) || founder2.EmployeeNo != "" {
		t.Fatalf("resume overwrote newer user fields: %+v", founder2)
	}

	// Verify org.tree_updated JSON shape.
	var env events.Envelope
	if err := json.Unmarshal([]byte(rdb.published[0]), &env); err != nil || env.Type != events.TypeOrgTreeUpdated {
		t.Fatalf("unexpected org broadcast envelope: %s err=%v", rdb.published[0], err)
	}
}

func TestGetOrgSnapshotCursorScanAndConcurrentInsertResilience(t *testing.T) {
	ctx := context.Background()
	userMap := make(map[string]*model.User, 2505)
	for i := 1; i <= 2500; i++ {
		uid := fmt.Sprintf("%08d", i)
		userMap[uid] = &model.User{
			UserID:   uid,
			Account:  fmt.Sprintf("acct_%05d", i),
			Nickname: fmt.Sprintf("User %d", i),
		}
	}
	users := &stubUserStore{users: userMap}
	users.onAfterFirstPage = func() {
		// Simulate a brand-new user registering concurrently between cursor page 1 and page 2.
		users.mu.Lock()
		users.users["00009999"] = &model.User{
			UserID:   "00009999",
			Account:  "acct_99999",
			Nickname: "ConcurrentJoiner",
		}
		users.mu.Unlock()
	}

	contacts := &stubContactDB{
		version: 1,
		orgCode: "O00001",
		depts: []*model.OrgDepartment{
			{DeptID: "d_root", DeptCode: "D00001", Name: "HQ", AncestorPath: "/", Version: 1},
		},
	}
	svc, err := New(Dependencies{
		Users:    users,
		Contacts: contacts,
	})
	if err != nil {
		t.Fatal(err)
	}

	snap, err := svc.GetOrgSnapshot(ctx)
	if err != nil {
		t.Fatalf("GetOrgSnapshot with >2000 users and mid-scan registration failed: %v", err)
	}
	if users.listAllCalls != 0 {
		t.Fatalf("expected zero offset ListAll calls during cursor snapshot, got %d", users.listAllCalls)
	}
	if users.cursorCalls != 2 {
		t.Fatalf("expected 2 cursor pages for 2501 users (pageSize=2000), got %d", users.cursorCalls)
	}
	if len(snap.Users) != 2501 {
		t.Fatalf("expected 2501 users including concurrent joiner, got %d", len(snap.Users))
	}
	if snap.Users[0].UserID != "00000001" || snap.Users[len(snap.Users)-1].UserID != "00009999" {
		t.Fatalf("unexpected first/last user order: first=%s last=%s", snap.Users[0].UserID, snap.Users[len(snap.Users)-1].UserID)
	}
}

// Simulate a lock left behind by a crashed process until lease expiry.
type recoveringOrgRedis struct {
	*stubOrgRedis
	attempts int
}

func (r *recoveringOrgRedis) SetNX(ctx context.Context, key string, value any, ttl time.Duration) *goredis.BoolCmd {
	r.attempts++
	if r.attempts == 1 {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) <= ttl {
			return goredis.NewBoolResult(false, fmt.Errorf("recovery cannot outwait previous lease"))
		}
		return goredis.NewBoolResult(false, nil)
	}
	return r.stubOrgRedis.SetNX(ctx, key, value, ttl)
}

func TestOrgStartupOutwaitsCrashedWriter(t *testing.T) {
	rdb := &recoveringOrgRedis{stubOrgRedis: &stubOrgRedis{}}
	journal := &testOrgJournal{p: &OrgWritePlan{RequestKey: "pending", Version: 2, Replace: true}}
	svc, err := New(Dependencies{Contacts: &stubContactDB{version: 1}, Redis: rdb, Journal: journal})
	if err != nil {
		t.Fatal(err)
	}
	applied, version, err := svc.ResumeOrgWrite(context.Background())
	if err != nil || !applied || version != 2 || journal.p != nil || rdb.attempts != 2 {
		t.Fatalf("startup recovery applied=%v version=%d attempts=%d err=%v", applied, version, rdb.attempts, err)
	}
}

func TestCrossInstanceOrgWriteDistributedLockSerialization(t *testing.T) {
	ctx := context.Background()
	sharedRedis := &stubOrgRedis{}
	sharedContacts := &stubContactDB{}
	sharedUsers := &stubUserStore{users: map[string]*model.User{
		"00000001": {UserID: "00000001", Account: "founder", Nickname: "Founder"},
		"00000002": {UserID: "00000002", Account: "alice", Nickname: "Alice"},
	}}
	sharedJournal := &testOrgJournal{}

	svcA, err := New(Dependencies{
		Users:    sharedUsers,
		Contacts: sharedContacts,
		Redis:    sharedRedis,
		EventHub: events.NewHub(sharedRedis),
		Journal:  sharedJournal,
	})
	if err != nil {
		t.Fatal(err)
	}
	svcB, err := New(Dependencies{
		Users:    sharedUsers,
		Contacts: sharedContacts,
		Redis:    sharedRedis,
		EventHub: events.NewHub(sharedRedis),
		Journal:  sharedJournal,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pre-hold om:org:write_lock on Redis from another owner -> timed-out contender fails closed without touching WAL.
	_ = sharedRedis.SetNX(ctx, "om:org:write_lock", "external-owner", 10*time.Second)
	shortCtx, cancel := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancel()
	if _, err := svcA.UpsertDepartment(shortCtx, &UpsertDepartmentReq{Path: "Eng/Core"}); err == nil {
		t.Fatalf("expected UpsertDepartment to fail closed when distributed org write lock is held")
	}
	sharedRedis.mu.Lock()
	delete(sharedRedis.kv, "om:org:write_lock")
	sharedRedis.mu.Unlock()

	// Concurrent ApplyOrgSnapshot + UpsertDepartment across 2 distinct Service instances serialize cleanly via Redis lock.
	var wg sync.WaitGroup
	errsCh := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		inst := svcA
		if i%2 == 1 {
			inst = svcB
		}
		idx := i
		go func() {
			defer wg.Done()
			_, uErr := inst.ApplyOrgSnapshot(ctx, "00000001", "founder", &ApplyOrgSnapshotReq{
				Departments: []OrgDeptPayload{
					{DeptID: "d_eng", Name: fmt.Sprintf("Engineering-%d", idx)},
				},
				Members: []OrgMemberPayload{
					{DeptID: "d_eng", UserID: "00000002", IsLeader: true},
				},
			})
			if uErr != nil && !errors.Is(uErr, repo.ErrOrgWriteSuperseded) {
				errsCh <- uErr
			}
		}()
	}
	wg.Wait()
	close(errsCh)
	for e := range errsCh {
		t.Fatalf("unexpected concurrent multi-instance org write error: %v", e)
	}
	sharedRedis.mu.Lock()
	_, stillLocked := sharedRedis.kv["om:org:write_lock"]
	sharedRedis.mu.Unlock()
	if stillLocked {
		t.Fatalf("expected om:org:write_lock released after concurrent writes completed")
	}
}

type fakeStrictTxRunner struct {
	mu            sync.Mutex
	writeAttempts int
	failFirst     error
	onRollback    func()
	snapshotCalls int
}

func (f *fakeStrictTxRunner) Transaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(repo.MarkInTransaction(ctx))
}

func (f *fakeStrictTxRunner) TransactionStrict(ctx context.Context, fn func(context.Context) error) error {
	for {
		f.mu.Lock()
		f.writeAttempts++
		attempt := f.writeAttempts
		retryErr := f.failFirst
		rollback := f.onRollback
		if attempt == 1 && retryErr != nil {
			f.failFirst = nil
		}
		f.mu.Unlock()
		err := fn(repo.MarkInTransaction(ctx))
		if attempt == 1 && retryErr != nil && err == nil {
			if rollback != nil {
				rollback()
			}
			continue
		}
		return err
	}
}

func (f *fakeStrictTxRunner) ReadSnapshot(ctx context.Context, fn func(context.Context) error) error {
	f.mu.Lock()
	f.snapshotCalls++
	f.mu.Unlock()
	return fn(repo.MarkInTransaction(ctx))
}

type fencedStubContactDB struct {
	*stubContactDB
	fenceCalls      int
	fencedReplCalls int
	rejectFence     bool
}

func (c *fencedStubContactDB) ClaimOrgWriteFence(ctx context.Context, expectedVersion int64, checkVersion bool, minVersion int64) (int64, error) {
	if !repo.IsInTransaction(ctx) {
		return 0, fmt.Errorf("ClaimOrgWriteFence called outside transaction")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fenceCalls++
	if c.rejectFence || (checkVersion && expectedVersion != c.version) {
		return 0, repo.ErrOrgWriteSuperseded
	}
	next := max(c.version+1, minVersion)
	c.version = next
	return next, nil
}

func (c *fencedStubContactDB) ReplaceOrgSnapshotFenced(ctx context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, version int64) error {
	if !repo.IsInTransaction(ctx) {
		return fmt.Errorf("ReplaceOrgSnapshotFenced called outside transaction")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fencedReplCalls++
	c.depts = depts
	c.members = members
	c.version = version
	return nil
}

type invalidatingStubUserStore struct {
	*stubUserStore
	invalidateCalls int
	lastIDs         []string
}

func (u *invalidatingStubUserStore) InvalidateUsers(_ context.Context, ids, _ []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.invalidateCalls++
	u.lastIDs = append([]string(nil), ids...)
}

func (u *invalidatingStubUserStore) SyncUserEpochAfterTx(context.Context, string, string, int64) {}

func TestOrgStrictTransactionFencingRetryAndSnapshotReads(t *testing.T) {
	ctx := context.Background()
	tx := &fakeStrictTxRunner{failFirst: errors.New("simulated write conflict retry")}
	rdb := &stubOrgRedis{}
	journal := &testOrgJournal{}
	users := &invalidatingStubUserStore{
		stubUserStore: &stubUserStore{
			users: map[string]*model.User{
				"u1": {UserID: "u1", Account: "alice", Nickname: "Alice", Status: model.UserStatusActive},
			},
		},
	}
	contacts := &fencedStubContactDB{stubContactDB: &stubContactDB{version: 5}}
	tx.onRollback = func() {
		contacts.mu.Lock()
		contacts.version = 5
		contacts.depts = nil
		contacts.members = nil
		contacts.mu.Unlock()
	}
	pageStore := &fakeOrgPageStore{contacts: contacts.stubContactDB, users: users.stubUserStore}
	svc, err := New(Dependencies{
		Users:     users,
		Contacts:  contacts,
		Redis:     rdb,
		EventHub:  events.NewHub(rdb),
		TxRunner:  tx,
		PageStore: pageStore,
		Journal:   journal,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. CommitOrgChanges retries cleanly, skips journal, fences via ClaimOrgWriteFence,
	// uses ReplaceOrgSnapshotFenced, invalidates cache & publishes event exactly once post-commit.
	ver5 := int64(5)
	resp, err := svc.CommitOrgChanges(ctx, "u1", "alice", &CommitOrgChangesReq{
		ExpectedVersion: &ver5,
		Departments:     []OrgDeptPayload{{DeptID: "d1", Name: "Eng"}},
		Members:         []OrgMemberPayload{{DeptID: "d1", UserID: "u1", IsLeader: true}},
	})
	if err != nil {
		t.Fatalf("CommitOrgChanges strict tx failed: %v", err)
	}
	if journal.p != nil {
		t.Fatal("expected strict tx path to bypass standalone WAL journal")
	}
	if tx.writeAttempts != 2 || contacts.fenceCalls != 2 || contacts.fencedReplCalls != 2 {
		t.Fatalf("expected 1 retry (2 attempts), got tx=%d fence=%d fencedRepl=%d",
			tx.writeAttempts, contacts.fenceCalls, contacts.fencedReplCalls)
	}
	if len(rdb.published) != 1 || users.invalidateCalls != 1 || resp.TreeVersion <= 5 {
		t.Fatalf("expected single post-commit publish and cache invalidation, got pub=%d inv=%d ver=%d",
			len(rdb.published), users.invalidateCalls, resp.TreeVersion)
	}

	// 2. Stale fenced writer returns ErrOrgWriteSuperseded with zero publish and zero cache invalidation.
	contacts.rejectFence = true
	curVer := resp.TreeVersion
	_, err = svc.CommitOrgChanges(ctx, "u1", "alice", &CommitOrgChangesReq{
		ExpectedVersion: &curVer,
		Departments:     []OrgDeptPayload{{DeptID: "d1", Name: "Stale"}},
		Members:         []OrgMemberPayload{{DeptID: "d1", UserID: "u1", IsLeader: true}},
	})
	if !errors.Is(err, repo.ErrOrgWriteSuperseded) {
		t.Fatalf("expected ErrOrgWriteSuperseded from fence rejection, got %v", err)
	}
	if len(rdb.published) != 1 || users.invalidateCalls != 1 {
		t.Fatalf("fenced writer must not publish or invalidate cache, got pub=%d inv=%d",
			len(rdb.published), users.invalidateCalls)
	}
	contacts.rejectFence = false

	// 3. UpsertDepartment runs inside TransactionStrict + ClaimOrgWriteFence.
	prevFence := contacts.fenceCalls
	if _, err := svc.UpsertDepartment(ctx, &UpsertDepartmentReq{Path: "Eng/Platform"}); err != nil {
		t.Fatalf("UpsertDepartment strict tx failed: %v", err)
	}
	if contacts.fenceCalls != prevFence+1 || len(rdb.published) != 2 {
		t.Fatalf("expected UpsertDepartment fenced tx + publish, got fenceDelta=%d pub=%d",
			contacts.fenceCalls-prevFence, len(rdb.published))
	}

	// 4. All org read entry points execute inside ReadSnapshot.
	if _, err := svc.GetOrgSnapshot(ctx); err != nil {
		t.Fatalf("GetOrgSnapshot failed: %v", err)
	}
	if _, err := svc.GetOrgOverview(ctx); err != nil {
		t.Fatalf("GetOrgOverview failed: %v", err)
	}
	if _, err := svc.GetOrgMemberships(ctx, 1); err != nil {
		t.Fatalf("GetOrgMemberships failed: %v", err)
	}
	if _, err := svc.QueryOrgUsers(ctx, &OrgUserPageQuery{Page: 1}); err != nil {
		t.Fatalf("QueryOrgUsers failed: %v", err)
	}
	if _, err := svc.QueryOrgEmployeeRecords(ctx, &OrgEmployeeRecordsQuery{Page: 1}); err != nil {
		t.Fatalf("QueryOrgEmployeeRecords failed: %v", err)
	}
	if tx.snapshotCalls != 5 {
		t.Fatalf("expected 5 ReadSnapshot calls across org readers, got %d", tx.snapshotCalls)
	}
}
