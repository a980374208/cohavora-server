// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/xlsx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/service/auth"
)

// Compile-time proof that auth.Service satisfies AuthAdminOps.
var _ AuthAdminOps = (auth.Service)(nil)

type stubAdminUserStore struct {
	mu           sync.Mutex
	seq          int64
	byID         map[string]*model.User
	byAcct       map[string]*model.User
	updatePwHits int
}

func newStubAdminUserStore() *stubAdminUserStore {
	return &stubAdminUserStore{
		byID:   make(map[string]*model.User),
		byAcct: make(map[string]*model.User),
	}
}

func (s *stubAdminUserStore) seed(u *model.User) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *u
	cp.PrimaryDeptIDs = append([]string(nil), u.PrimaryDeptIDs...)
	cp.SearchTokens = append([]string(nil), u.SearchTokens...)
	s.byID[cp.UserID] = &cp
	s.byAcct[cp.Account] = &cp
}

func (s *stubAdminUserStore) Create(_ context.Context, users []*model.User) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range users {
		if _, dup := s.byAcct[u.Account]; dup {
			return errs.ErrDuplicateKey.WrapMsg("duplicate account")
		}
		cp := *u
		cp.PrimaryDeptIDs = append([]string(nil), u.PrimaryDeptIDs...)
		cp.SearchTokens = append([]string(nil), u.SearchTokens...)
		s.byID[cp.UserID] = &cp
		s.byAcct[cp.Account] = &cp
	}
	return nil
}

func (s *stubAdminUserStore) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := s.byID[id]; ok {
			cp := *u
			cp.PrimaryDeptIDs = append([]string(nil), u.PrimaryDeptIDs...)
			cp.SearchTokens = append([]string(nil), u.SearchTokens...)
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *stubAdminUserStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, userIDs)
}

func (s *stubAdminUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byAcct[account]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	cp := *u
	cp.PrimaryDeptIDs = append([]string(nil), u.PrimaryDeptIDs...)
	cp.SearchTokens = append([]string(nil), u.SearchTokens...)
	return &cp, nil
}

func (s *stubAdminUserStore) FindByAccounts(_ context.Context, accounts []string) ([]*model.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.User
	for _, acct := range accounts {
		if u, ok := s.byAcct[acct]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *stubAdminUserStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return s.GetByAccount(ctx, identifier)
}

func (s *stubAdminUserStore) SearchByPrefix(_ context.Context, _, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (s *stubAdminUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (s *stubAdminUserStore) UpdateProfile(_ context.Context, userID, _ string, fields map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byID[userID]
	if !ok {
		return errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	if v, ok := fields["nickname"].(string); ok {
		u.Nickname = v
	}
	if v, ok := fields["email"].(string); ok {
		u.Email = v
	}
	if v, ok := fields["phone"].(string); ok {
		u.Phone = v
	}
	if v, ok := fields["job_title"].(string); ok {
		u.JobTitle = v
	}
	if v, ok := fields["signature"].(string); ok {
		u.Signature = v
	}
	if v, ok := fields["avatar_url"].(string); ok {
		u.AvatarURL = v
	}
	if v, ok := fields["employee_no"].(string); ok {
		u.EmployeeNo = v
	}
	if v, ok := fields["primary_dept_ids"].([]string); ok {
		u.PrimaryDeptIDs = append([]string(nil), v...)
	}
	if v, ok := fields["search_tokens"].([]string); ok {
		u.SearchTokens = append([]string(nil), v...)
	}
	return nil
}

func (s *stubAdminUserStore) UpdatePassword(_ context.Context, userID, _, passwordHash string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	s.updatePwHits++
	u.Password = passwordHash
	u.SaltValue = ""
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (s *stubAdminUserStore) IncrementAuthEpoch(_ context.Context, userID, _ string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (s *stubAdminUserStore) UpdateStatusAndBumpEpoch(_ context.Context, userID, _ string, status int32) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byID[userID]
	if !ok {
		return 0, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	u.Status = status
	u.AuthEpoch++
	return u.AuthEpoch, nil
}

func (s *stubAdminUserStore) NextUserID(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return fmt.Sprintf("%08d", s.seq), nil
}

type stubAdminContactDB struct {
	mu          sync.Mutex
	depts       []*model.OrgDepartment
	members     []*model.UserDepartmentMember
	records     []*model.OrgEmployeeRecord
	orgCode     string
	deptSeq     int64
	empSeq      int64
	treeVersion int64
}

func (s *stubAdminContactDB) ListDepartments(_ context.Context) ([]*model.OrgDepartment, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*model.OrgDepartment(nil), s.depts...), s.treeVersion, nil
}

func (s *stubAdminContactDB) GetDepartment(_ context.Context, deptID string) (*model.OrgDepartment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.depts {
		if d.DeptID == deptID {
			return d, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubAdminContactDB) UpsertDepartment(_ context.Context, dept *model.OrgDepartment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, d := range s.depts {
		if d.DeptID == dept.DeptID {
			s.depts[i] = dept
			return nil
		}
	}
	s.depts = append(s.depts, dept)
	return nil
}

func (s *stubAdminContactDB) EnsureDepartmentPath(_ context.Context, slashPath string) ([]*model.OrgDepartment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.orgCode == "" {
		s.orgCode = "O00001"
	}
	parts := strings.Split(strings.TrimSpace(slashPath), "/")
	parentID := ""
	ancestorPath := "/"
	out := make([]*model.OrgDepartment, 0, len(parts))
	for _, raw := range parts {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		var found *model.OrgDepartment
		for _, d := range s.depts {
			if d.ParentID == parentID && d.Name == name {
				found = d
				break
			}
		}
		if found == nil {
			s.deptSeq++
			code := fmt.Sprintf("D%05d", s.deptSeq)
			found = &model.OrgDepartment{
				DeptID:       "dept_" + code,
				DeptCode:     code,
				ParentID:     parentID,
				Name:         name,
				AncestorPath: ancestorPath,
			}
			s.depts = append(s.depts, found)
		}
		out = append(out, found)
		parentID = found.DeptID
		ancestorPath = ancestorPath + found.DeptID + "/"
	}
	return out, nil
}

func (s *stubAdminContactDB) SetUserDepartments(_ context.Context, userID string, deptIDs []string, isLeader bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	filtered := s.members[:0]
	for _, m := range s.members {
		if m.UserID != userID {
			filtered = append(filtered, m)
		}
	}
	s.members = filtered
	for i, deptID := range deptIDs {
		s.members = append(s.members, &model.UserDepartmentMember{
			DeptID:    deptID,
			UserID:    userID,
			IsLeader:  isLeader,
			SortOrder: int32(i),
		})
	}
	return nil
}

func (s *stubAdminContactDB) ListDepartmentMembers(_ context.Context, deptID string, _, _ int64) ([]*model.UserDepartmentMember, int64, error) {
	return nil, 0, nil
}
func (s *stubAdminContactDB) ListAllDepartmentMembers(_ context.Context) ([]*model.UserDepartmentMember, error) {
	return s.members, nil
}
func (s *stubAdminContactDB) ListUserDepartments(_ context.Context, userID string) ([]*model.UserDepartmentMember, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.UserDepartmentMember
	for _, m := range s.members {
		if m.UserID == userID {
			out = append(out, m)
		}
	}
	return out, nil
}
func (s *stubAdminContactDB) ListUsersDepartments(_ context.Context, _ []string) (map[string][]*model.UserDepartmentMember, error) {
	return nil, nil
}
func (s *stubAdminContactDB) ReplaceOrgSnapshot(_ context.Context, _ []*model.OrgDepartment, _ []*model.UserDepartmentMember, minVersion int64) (int64, error) {
	return minVersion, nil
}
func (s *stubAdminContactDB) BumpOrgTreeVersion(_ context.Context, minVersion int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := minVersion
	if s.treeVersion >= next {
		next = s.treeVersion + 1
	}
	s.treeVersion = next
	return next, nil
}
func (s *stubAdminContactDB) GetOrgTreeMemberCounts(_ context.Context) (bool, error) { return false, nil }
func (s *stubAdminContactDB) SetOrgTreeMemberCounts(_ context.Context, _ bool) error { return nil }
func (s *stubAdminContactDB) GetCrossDepartmentProfileDetails(_ context.Context) (bool, error) {
	return true, nil
}
func (s *stubAdminContactDB) SetCrossDepartmentProfileDetails(_ context.Context, _ bool) error {
	return nil
}
func (s *stubAdminContactDB) GetOrgMemberVisibility(_ context.Context) (string, error) {
	return model.OrgMemberVisibilityAll, nil
}
func (s *stubAdminContactDB) SetOrgMemberVisibility(_ context.Context, _ string) error { return nil }
func (s *stubAdminContactDB) GetOrgCode(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.orgCode, nil
}
func (s *stubAdminContactDB) EnsureOrgCode(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.orgCode == "" {
		s.orgCode = "O00001"
	}
	return s.orgCode, nil
}
func (s *stubAdminContactDB) AllocateDeptCode(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deptSeq++
	return fmt.Sprintf("D%05d", s.deptSeq), nil
}
func (s *stubAdminContactDB) AllocateEmployeeNo(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.empSeq++
	return fmt.Sprintf("E%05d", s.empSeq), nil
}
func (s *stubAdminContactDB) CreateEmployeeRecord(_ context.Context, rec *model.OrgEmployeeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	cp.DeptNames = append([]string(nil), rec.DeptNames...)
	s.records = append(s.records, &cp)
	return nil
}
func (s *stubAdminContactDB) UpdateActiveEmployeeRecord(_ context.Context, userID, nickname, jobTitle string, deptNames []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if r.UserID == userID && r.Status == model.OrgEmployeeStatusActive {
			if nickname != "" {
				r.Nickname = nickname
			}
			r.JobTitle = jobTitle
			if deptNames != nil {
				r.DeptNames = append([]string(nil), deptNames...)
			}
		}
	}
	return nil
}
func (s *stubAdminContactDB) MarkEmployeeRecordRemoved(_ context.Context, _ string, _ int64, _, _, _ string, _ []string) (int64, error) {
	return 0, nil
}
func (s *stubAdminContactDB) ListUserEmployeeRecords(_ context.Context, userID string) ([]*model.OrgEmployeeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*model.OrgEmployeeRecord
	for _, r := range s.records {
		if r.UserID == userID {
			out = append(out, r)
		}
	}
	return out, nil
}
func (s *stubAdminContactDB) ListAllEmployeeRecords(_ context.Context) ([]*model.OrgEmployeeRecord, error) {
	return s.records, nil
}
func (s *stubAdminContactDB) ListRelations(_ context.Context, _ string, _ int64) ([]*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubAdminContactDB) GetRelation(_ context.Context, _, _ string) (*model.ContactRelation, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubAdminContactDB) EnsurePersonalContact(_ context.Context, _, _ string) (*model.ContactRelation, error) {
	return nil, nil
}
func (s *stubAdminContactDB) UpsertRelation(_ context.Context, _ *model.ContactRelation) error {
	return nil
}
func (s *stubAdminContactDB) RemoveRelation(_ context.Context, _, _ string) error { return nil }
func (s *stubAdminContactDB) IsBlocked(_ context.Context, _, _ string) (bool, error) {
	return false, nil
}
func (s *stubAdminContactDB) ListGroups(_ context.Context, _ string) ([]*model.ContactGroup, error) {
	return nil, nil
}
func (s *stubAdminContactDB) UpsertGroup(_ context.Context, _ *model.ContactGroup) error { return nil }
func (s *stubAdminContactDB) DeleteGroup(_ context.Context, _, _ string) error           { return nil }
func (s *stubAdminContactDB) CreateRequest(_ context.Context, _ *model.ContactRequest) error {
	return nil
}
func (s *stubAdminContactDB) GetRequest(_ context.Context, _ string) (*model.ContactRequest, error) {
	return nil, errs.ErrRecordNotFound
}
func (s *stubAdminContactDB) FindPendingRequest(_ context.Context, _, _ string) (*model.ContactRequest, error) {
	return nil, nil
}
func (s *stubAdminContactDB) UpdateRequestStatus(_ context.Context, _ string, _, _ int32, _ int64) (bool, error) {
	return false, nil
}
func (s *stubAdminContactDB) ListRequests(_ context.Context, _ string, _ int64) ([]*model.ContactRequest, error) {
	return nil, nil
}

type stubAdminRedis struct {
	goredis.UniversalClient
	mu        sync.Mutex
	kv        map[string]string
	ttls      map[string]time.Duration
	published []struct {
		channel string
		payload string
	}
}

func newStubAdminRedis() *stubAdminRedis {
	return &stubAdminRedis{
		kv:   make(map[string]string),
		ttls: make(map[string]time.Duration),
	}
}

func (r *stubAdminRedis) Get(_ context.Context, key string) *goredis.StringCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.kv[key]
	if !ok {
		return goredis.NewStringResult("", goredis.Nil)
	}
	return goredis.NewStringResult(v, nil)
}

func (r *stubAdminRedis) Set(_ context.Context, key string, val any, expiration time.Duration) *goredis.StatusCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kv[key] = fmt.Sprint(val)
	r.ttls[key] = expiration
	return goredis.NewStatusResult("OK", nil)
}

func (r *stubAdminRedis) Del(_ context.Context, keys ...string) *goredis.IntCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	var deleted int64
	for _, k := range keys {
		if _, ok := r.kv[k]; ok {
			delete(r.kv, k)
			delete(r.ttls, k)
			deleted++
		}
	}
	return goredis.NewIntResult(deleted, nil)
}

func (r *stubAdminRedis) Publish(_ context.Context, channel string, msg any) *goredis.IntCmd {
	r.mu.Lock()
	defer r.mu.Unlock()
	var raw string
	switch v := msg.(type) {
	case []byte:
		raw = string(v)
	case string:
		raw = v
	default:
		raw = fmt.Sprint(v)
	}
	r.published = append(r.published, struct {
		channel string
		payload string
	}{channel: channel, payload: raw})
	return goredis.NewIntResult(1, nil)
}

type stubAuthAdminOps struct {
	mu          sync.Mutex
	statusReqs  []*dto.SetUserAccountStatusReq
	revokeReqs  []*dto.RevokeAllUserSessionsReq
	kickedCount int
}

func (a *stubAuthAdminOps) RevokeAllUserSessions(_ context.Context, req *dto.RevokeAllUserSessionsReq) (*dto.RevokeAllUserSessionsResp, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	cp := *req
	a.revokeReqs = append(a.revokeReqs, &cp)
	return &dto.RevokeAllUserSessionsResp{KickedSessions: a.kickedCount}, nil
}

func (a *stubAuthAdminOps) SetUserAccountStatus(_ context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	cp := *req
	a.statusReqs = append(a.statusReqs, &cp)
	kicked := 0
	if req.Status == model.UserStatusDisabled {
		kicked = a.kickedCount
	}
	return &dto.SetUserAccountStatusResp{Updated: true, KickedSessions: kicked}, nil
}

func newTestJWTManager() *jwt.Manager {
	return jwt.NewManager(jwt.Options{
		Secret:  "0123456789abcdef0123456789abcdef",
		Expires: 24 * time.Hour,
	})
}

func mustHash(t *testing.T, plain string) string {
	t.Helper()
	h, err := password.Hash(plain)
	if err != nil {
		t.Fatalf("password.Hash failed: %v", err)
	}
	return h
}

func TestAdminLoginAndFounderAllowlistChecks(t *testing.T) {
	users := newStubAdminUserStore()
	pwHash := mustHash(t, "FounderPass#1")
	users.seed(&model.User{
		UserID:    "00000001",
		Account:   "founder_acct",
		Nickname:  "Founder One",
		Password:  pwHash,
		Status:    model.UserStatusActive,
		AuthEpoch: 2,
	})
	users.seed(&model.User{
		UserID:    "00000002",
		Account:   "normal_acct",
		Nickname:  "Normal User",
		Password:  pwHash,
		Status:    model.UserStatusActive,
		AuthEpoch: 1,
	})
	users.seed(&model.User{
		UserID:    "00000003",
		Account:   "disabled_founder",
		Nickname:  "Disabled",
		Password:  pwHash,
		Status:    model.UserStatusDisabled,
		AuthEpoch: 1,
	})

	rdb := newStubAdminRedis()
	svc := NewService(Options{
		Users:       users,
		Redis:       rdb,
		AdminJWT:    newTestJWTManager(),
		OrgFounders: []string{"00000001", "disabled_founder", " 00000001 ", ""},
	})

	// Validation error on empty fields.
	if _, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "", Password: "x"}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError, got %v", err)
	}
	// Unknown account or wrong password -> 100002 PasswordErr.
	if _, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "missing", Password: "FounderPass#1"}); !errs.IsCode(err, errs.PasswordErr) {
		t.Fatalf("expected PasswordErr for unknown user, got %v", err)
	}
	if _, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "founder_acct", Password: "wrong"}); !errs.IsCode(err, errs.PasswordErr) {
		t.Fatalf("expected PasswordErr for wrong password, got %v", err)
	}
	// Disabled founder -> 100012 AccountDisabledError.
	if _, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "disabled_founder", Password: "FounderPass#1"}); !errs.IsCode(err, errs.AccountDisabledError) {
		t.Fatalf("expected AccountDisabledError, got %v", err)
	}
	// Non-founder -> 1002 NoPermissionError.
	if _, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "normal_acct", Password: "FounderPass#1"}); !errs.IsCode(err, errs.NoPermissionError) {
		t.Fatalf("expected NoPermissionError for non-founder, got %v", err)
	}

	// Successful login matched by UserID ("00000001").
	resp, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{Account: "founder_acct", Password: "FounderPass#1"})
	if err != nil {
		t.Fatalf("AdminLogin failed: %v", err)
	}
	if resp.AdminAccount != "founder_acct" || resp.Nickname != "Founder One" || resp.AdminToken == "" {
		t.Fatalf("unexpected login resp: %+v", resp)
	}
	if got := rdb.kv[redisrepo.AdminTokenKey("00000001")]; got != resp.AdminToken {
		t.Fatalf("Redis admin token mismatch: got %q, want %q", got, resp.AdminToken)
	}
	if ttl := rdb.ttls[redisrepo.AdminTokenKey("00000001")]; ttl != 24*time.Hour {
		t.Fatalf("Redis admin token TTL = %v, want 24h", ttl)
	}

	me := svc.GetMe(context.Background(), &model.User{UserID: "00000001", Account: "founder_acct", Nickname: "Founder One"})
	if me.FoundersCount != 2 || me.UserID != "00000001" || me.Account != "founder_acct" {
		t.Fatalf("unexpected GetMe resp: %+v", me)
	}
}

func TestVerifyFounderToken401Vs403AndLogout(t *testing.T) {
	users := newStubAdminUserStore()
	pwHash := mustHash(t, "FounderPass#1")
	users.seed(&model.User{
		UserID:    "00000001",
		Account:   "founder_acct",
		Nickname:  "Founder One",
		Password:  pwHash,
		Status:    model.UserStatusActive,
		AuthEpoch: 1,
	})
	users.seed(&model.User{
		UserID:    "00000002",
		Account:   "non_founder",
		Nickname:  "Non Founder",
		Password:  pwHash,
		Status:    model.UserStatusActive,
		AuthEpoch: 1,
	})

	rdb := newStubAdminRedis()
	jwtMgr := newTestJWTManager()
	svc := NewService(Options{
		Users:       users,
		Redis:       rdb,
		AdminJWT:    jwtMgr,
		OrgFounders: []string{"founder_acct"},
	})

	loginResp, err := svc.AdminLogin(context.Background(), &dto.AdminLoginReq{
		Account:  "founder_acct",
		Password: "FounderPass#1",
	})
	if err != nil {
		t.Fatalf("AdminLogin failed: %v", err)
	}

	// Valid founder token returns founder user.
	founder, err := svc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	if err != nil {
		t.Fatalf("VerifyFounderToken failed: %v", err)
	}
	if founder.UserID != "00000001" {
		t.Fatalf("VerifyFounderToken returned UserID=%q, want 00000001", founder.UserID)
	}

	// --- 401 token/session failures (1501..1507) ---
	assert401Code := func(name string, gotErr error) {
		t.Helper()
		code := errs.ExtractCode(gotErr)
		if code < errs.TokenExpiredError || code > errs.TokenNotExistError {
			t.Fatalf("%s: err=%v (code=%d), want HTTP 401 token code in [1501..1507]", name, gotErr, code)
		}
	}

	_, err = svc.VerifyFounderToken(context.Background(), "   ")
	assert401Code("empty_token", err)

	_, err = svc.VerifyFounderToken(context.Background(), "not-a-jwt")
	assert401Code("malformed_token", err)

	otherMgr := jwt.NewManager(jwt.Options{Secret: "other-secret-0123456789abcdef012345", Expires: time.Hour})
	wrongSigTok, _, _, _ := otherMgr.CreateAccessToken(jwt.AccessClaims{UserID: "00000001", AuthEpoch: 1, TokenType: "admin"}, time.Hour)
	_, err = svc.VerifyFounderToken(context.Background(), wrongSigTok)
	assert401Code("wrong_signature", err)

	// Regular public access token with same secret must be rejected as 401 (TokenType != "admin").
	userAccessTok, _, _, _ := jwtMgr.CreateAccessToken(jwt.AccessClaims{UserID: "00000001", SessionID: "sess_1", AuthEpoch: 1, TokenType: "access"}, time.Hour)
	_, err = svc.VerifyFounderToken(context.Background(), userAccessTok)
	assert401Code("non_admin_token_type", err)

	// Expired token -> 1501 TokenExpiredError (401).
	expiredTok, _, _, _ := jwtMgr.CreateAccessToken(jwt.AccessClaims{UserID: "00000001", AuthEpoch: 1, TokenType: "admin"}, -2*time.Minute)
	_, err = svc.VerifyFounderToken(context.Background(), expiredTok)
	assert401Code("expired_token", err)

	// Mismatched Redis stored token -> 1502 TokenInvalidError (401).
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("00000001"), "newer-admin-token", time.Hour)
	_, err = svc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	assert401Code("redis_token_mismatch", err)

	// Missing Redis key after AdminLogout -> 1502 TokenInvalidError (401).
	if err := svc.AdminLogout(context.Background(), "00000001"); err != nil {
		t.Fatalf("AdminLogout failed: %v", err)
	}
	_, err = svc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	assert401Code("logged_out_missing_redis_key", err)

	// --- 403 founder/epoch/status failures (1002 NoPermissionError) ---
	assert403Code := func(name string, gotErr error) {
		t.Helper()
		if !errs.IsCode(gotErr, errs.NoPermissionError) {
			t.Fatalf("%s: err=%v (code=%d), want HTTP 403 NoPermissionError (%d)", name, gotErr, errs.ExtractCode(gotErr), errs.NoPermissionError)
		}
	}

	// Restore valid token in Redis for 403 tests.
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("00000001"), loginResp.AdminToken, time.Hour)

	// 1. Empty founders list.
	emptyFoundersSvc := NewService(Options{
		Users:    users,
		Redis:    rdb,
		AdminJWT: jwtMgr,
	})
	_, err = emptyFoundersSvc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	assert403Code("empty_founders", err)

	// 2. AuthEpoch mismatch.
	users.seed(&model.User{
		UserID:    "00000001",
		Account:   "founder_acct",
		Nickname:  "Founder One",
		Password:  pwHash,
		Status:    model.UserStatusActive,
		AuthEpoch: 99,
	})
	_, err = svc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	assert403Code("auth_epoch_mismatch", err)

	// 3. Disabled account.
	users.seed(&model.User{
		UserID:    "00000001",
		Account:   "founder_acct",
		Nickname:  "Founder One",
		Password:  pwHash,
		Status:    model.UserStatusDisabled,
		AuthEpoch: 1,
	})
	_, err = svc.VerifyFounderToken(context.Background(), loginResp.AdminToken)
	assert403Code("disabled_founder", err)

	// 4. User not in founder allowlist even if holding Redis admin token.
	nonFounderTok, _, _, _ := jwtMgr.CreateAccessToken(jwt.AccessClaims{UserID: "00000002", AuthEpoch: 1, TokenType: "admin"}, time.Hour)
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("00000002"), nonFounderTok, time.Hour)
	_, err = svc.VerifyFounderToken(context.Background(), nonFounderTok)
	assert403Code("non_founder_user", err)

	// 5. Missing user in store.
	missingUserTok, _, _, _ := jwtMgr.CreateAccessToken(jwt.AccessClaims{UserID: "99999999", AuthEpoch: 1, TokenType: "admin"}, time.Hour)
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("99999999"), missingUserTok, time.Hour)
	_, err = svc.VerifyFounderToken(context.Background(), missingUserTok)
	assert403Code("missing_user", err)
}

func TestSetUserStatusAndForceLogoutUser(t *testing.T) {
	rdb := newStubAdminRedis()
	authOps := &stubAuthAdminOps{kickedCount: 3}
	svc := NewService(Options{
		Auth:  authOps,
		Redis: rdb,
	})

	// Reject invalid status.
	if _, err := svc.SetUserStatus(context.Background(), &dto.SetUserAccountStatusReq{UserID: "00000001", Status: 2}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for invalid status, got %v", err)
	}

	// Enabling user keeps existing admin token if any.
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("00000001"), "tok-1", time.Hour)
	resp, err := svc.SetUserStatus(context.Background(), &dto.SetUserAccountStatusReq{UserID: "00000001", Status: model.UserStatusActive})
	if err != nil || !resp.Updated || resp.KickedSessions != 0 {
		t.Fatalf("SetUserStatus enable unexpected: resp=%+v err=%v", resp, err)
	}
	if _, ok := rdb.kv[redisrepo.AdminTokenKey("00000001")]; !ok {
		t.Fatal("expected admin token to remain when enabling user")
	}

	// Disabling user delegates to Auth and deletes om:admin:token:<userID>.
	resp, err = svc.SetUserStatus(context.Background(), &dto.SetUserAccountStatusReq{UserID: "00000001", Status: model.UserStatusDisabled, Reason: "policy"})
	if err != nil || !resp.Updated || resp.KickedSessions != 3 {
		t.Fatalf("SetUserStatus disable unexpected: resp=%+v err=%v", resp, err)
	}
	if _, ok := rdb.kv[redisrepo.AdminTokenKey("00000001")]; ok {
		t.Fatal("expected admin token to be deleted on user disable")
	}

	// ForceLogoutUser defaults BumpEpoch=true and Reason="admin_kick", and deletes admin token.
	rdb.Set(context.Background(), redisrepo.AdminTokenKey("00000002"), "tok-2", time.Hour)
	kickResp, err := svc.ForceLogoutUser(context.Background(), &dto.ForceLogoutUserReq{UserID: " 00000002 "})
	if err != nil || kickResp.KickedSessions != 3 {
		t.Fatalf("ForceLogoutUser unexpected: resp=%+v err=%v", kickResp, err)
	}
	if _, ok := rdb.kv[redisrepo.AdminTokenKey("00000002")]; ok {
		t.Fatal("expected admin token to be deleted on ForceLogoutUser")
	}
	if len(authOps.revokeReqs) != 1 || !authOps.revokeReqs[0].BumpEpoch || authOps.revokeReqs[0].Reason != model.RevokeReasonAdminKick || authOps.revokeReqs[0].UserID != "00000002" {
		t.Fatalf("unexpected default RevokeAllUserSessionsReq: %+v", authOps.revokeReqs)
	}

	// Explicit BumpEpoch=false and custom Reason are respected.
	falseVal := false
	_, err = svc.ForceLogoutUser(context.Background(), &dto.ForceLogoutUserReq{
		UserID:    "00000002",
		Reason:    "security_review",
		BumpEpoch: &falseVal,
	})
	if err != nil {
		t.Fatalf("ForceLogoutUser explicit false failed: %v", err)
	}
	if len(authOps.revokeReqs) != 2 || authOps.revokeReqs[1].BumpEpoch || authOps.revokeReqs[1].Reason != "security_review" {
		t.Fatalf("unexpected explicit RevokeAllUserSessionsReq: %+v", authOps.revokeReqs[1])
	}
}

func TestImportUsersBoundedBcryptConcurrencyPool(t *testing.T) {
	users := newStubAdminUserStore()
	contacts := &stubAdminContactDB{}
	rdb := newStubAdminRedis()

	var (
		activeWorkers    atomic.Int32
		maxActiveWorkers atomic.Int32
		hashCount        atomic.Int32
	)
	const poolSize = 3
	svc := NewService(Options{
		Users:         users,
		Contacts:      contacts,
		Redis:         rdb,
		BcryptWorkers: poolSize,
		HashFunc: func(plain string) (string, error) {
			cur := activeWorkers.Add(1)
			for {
				prev := maxActiveWorkers.Load()
				if cur <= prev || maxActiveWorkers.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			activeWorkers.Add(-1)
			hashCount.Add(1)
			return "$2a$04$mockhash_" + plain, nil
		},
	})

	rows := make([]xlsx.ImportUserRow, 12)
	for i := range rows {
		rows[i] = xlsx.ImportUserRow{
			Account:  fmt.Sprintf("pool_user_%02d", i),
			Nickname: fmt.Sprintf("Pool User %02d", i),
			Password: "Password123",
		}
	}

	resp, err := svc.ImportUsers(context.Background(), rows)
	if err != nil {
		t.Fatalf("ImportUsers failed: %v", err)
	}
	if resp.CreatedCount != 12 || resp.ImportedCount != 12 {
		t.Fatalf("unexpected counts: %+v", resp)
	}
	if got := hashCount.Load(); got != 12 {
		t.Fatalf("hashCount = %d, want 12", got)
	}
	if peak := maxActiveWorkers.Load(); peak > poolSize || peak < 2 {
		t.Fatalf("maxActiveWorkers = %d, want in [2, %d]", peak, poolSize)
	}

	// Default pool size matches max(1, GOMAXPROCS(0)/4).
	defaultSvc := NewService(Options{})
	wantDefault := max(1, runtime.GOMAXPROCS(0)/4)
	if defaultSvc.bcryptWorkers != wantDefault {
		t.Fatalf("default bcryptWorkers = %d, want %d", defaultSvc.bcryptWorkers, wantDefault)
	}
}

func TestImportUsersCreateUpdateDepartmentsSearchTokensAndEvents(t *testing.T) {
	users := newStubAdminUserStore()
	contacts := &stubAdminContactDB{}
	rdb := newStubAdminRedis()
	reg := metrics.NewRegistry()
	hub := events.NewHub(rdb)

	// Seed an existing user without password change, plus initial department update.
	existingHash := mustHash(t, "ExistingPass1")
	users.seed(&model.User{
		UserID:         "00000099",
		Account:        "bob",
		Nickname:       "Bob Old",
		Password:       existingHash,
		EmployeeNo:     "E00099",
		Email:          "bob.old@example.com",
		JobTitle:       "QA",
		PrimaryDeptIDs: []string{"dept_old"},
		Status:         model.UserStatusActive,
		AuthEpoch:      3,
	})
	contacts.records = append(contacts.records, &model.OrgEmployeeRecord{
		RecordID:   "emprec_old",
		OrgCode:    "O00001",
		EmployeeNo: "E00099",
		UserID:     "00000099",
		Account:    "bob",
		Nickname:   "Bob Old",
		JobTitle:   "QA",
		DeptNames:  []string{"旧部门"},
		Status:     model.OrgEmployeeStatusActive,
	})

	svc := NewService(Options{
		Users:    users,
		Contacts: contacts,
		Redis:    rdb,
		EventHub: hub,
		Metrics:  reg,
		HashFunc: func(plain string) (string, error) {
			return password.Hash(plain)
		},
	})

	rows := []xlsx.ImportUserRow{
		{
			Account:    "alice",
			Nickname:   "张伟",
			Password:   "AlicePass1",
			Email:      "alice@example.com",
			Phone:      "13800138001",
			JobTitle:   "音视频架构师",
			Department: "研发中心 / 音视频组",
			IsLeader:   "true",
			Signature:  "Low latency",
			AvatarURL:  "https://cdn.example.com/alice.png",
		},
		{
			Account:    "bob",
			Nickname:   "Bob New",
			Password:   "", // keep existing password
			JobTitle:   "高级测试",
			Department: "研发中心/测试组",
			IsLeader:   "1",
		},
	}

	resp, err := svc.ImportUsers(context.Background(), rows)
	if err != nil {
		t.Fatalf("ImportUsers failed: %v", err)
	}
	if resp.ImportedCount != 2 || resp.CreatedCount != 1 || resp.UpdatedCount != 1 {
		t.Fatalf("unexpected import counts: %+v", resp)
	}
	if len(resp.CreatedUserIDs) != 1 || resp.CreatedUserIDs[0] != "00000001" {
		t.Fatalf("CreatedUserIDs = %v, want [00000001]", resp.CreatedUserIDs)
	}
	if len(resp.UpdatedUserIDs) != 1 || resp.UpdatedUserIDs[0] != "00000099" {
		t.Fatalf("UpdatedUserIDs = %v, want [00000099]", resp.UpdatedUserIDs)
	}
	if len(resp.CreatedDeptPaths) != 2 {
		t.Fatalf("CreatedDeptPaths = %v, want 2 created paths", resp.CreatedDeptPaths)
	}
	if resp.TreeVersion == 0 || resp.OrgTreeNotifiedTo != resp.TreeVersion {
		t.Fatalf("unexpected TreeVersion=%d OrgTreeNotifiedTo=%d", resp.TreeVersion, resp.OrgTreeNotifiedTo)
	}

	// Verify created user: 8-digit ID, EmployeeNo, bcrypt hash, SearchTokens with department name, employee record.
	alice, err := users.GetByAccount(context.Background(), "alice")
	if err != nil {
		t.Fatalf("GetByAccount(alice) failed: %v", err)
	}
	if alice.EmployeeNo != "E00001" || len(alice.PrimaryDeptIDs) != 1 || alice.AvatarURL != "https://cdn.example.com/alice.png" {
		t.Fatalf("unexpected alice fields: %+v", alice)
	}
	if !password.Verify(alice.Password, "AlicePass1") {
		t.Fatal("alice password hash verification failed")
	}
	if !slices.Contains(alice.SearchTokens, "音视频组") || !slices.Contains(alice.SearchTokens, "伟") || !slices.Contains(alice.SearchTokens, "e00001") {
		t.Fatalf("alice SearchTokens missing expected tokens: %+v", alice.SearchTokens)
	}
	if slices.Contains(alice.SearchTokens, alice.UserID) {
		t.Fatalf("alice SearchTokens must not index UserID: %+v", alice.SearchTokens)
	}

	// Verify department memberships & leader flags.
	aliceDepts, _ := contacts.ListUserDepartments(context.Background(), alice.UserID)
	if len(aliceDepts) != 1 || !aliceDepts[0].IsLeader {
		t.Fatalf("expected alice to be leader of leaf dept, got %+v", aliceDepts)
	}
	aliceRecs, _ := contacts.ListUserEmployeeRecords(context.Background(), alice.UserID)
	if len(aliceRecs) != 1 || aliceRecs[0].EmployeeNo != "E00001" || !slices.Contains(aliceRecs[0].DeptNames, "音视频组") {
		t.Fatalf("unexpected alice employee records: %+v", aliceRecs)
	}

	// Verify existing user update: kept email & password, updated nickname/dept/search_tokens/employee record.
	bob, err := users.GetByAccount(context.Background(), "bob")
	if err != nil {
		t.Fatalf("GetByAccount(bob) failed: %v", err)
	}
	if bob.Nickname != "Bob New" || bob.Email != "bob.old@example.com" || bob.JobTitle != "高级测试" || bob.EmployeeNo != "E00099" {
		t.Fatalf("unexpected bob fields: %+v", bob)
	}
	if bob.AuthEpoch != 3 || users.updatePwHits != 0 || !password.Verify(bob.Password, "ExistingPass1") {
		t.Fatalf("bob password/epoch unexpectedly modified: epoch=%d hits=%d", bob.AuthEpoch, users.updatePwHits)
	}
	if !slices.Contains(bob.SearchTokens, "测试组") {
		t.Fatalf("bob SearchTokens missing updated department name: %+v", bob.SearchTokens)
	}
	bobRecs, _ := contacts.ListUserEmployeeRecords(context.Background(), "00000099")
	if len(bobRecs) != 1 || bobRecs[0].Nickname != "Bob New" || bobRecs[0].JobTitle != "高级测试" || !slices.Contains(bobRecs[0].DeptNames, "测试组") {
		t.Fatalf("unexpected updated bob employee record: %+v", bobRecs)
	}

	// Now test updating existing user WITH a new password -> calls UpdatePassword and bumps AuthEpoch.
	_, err = svc.ImportUsers(context.Background(), []xlsx.ImportUserRow{
		{Account: "bob", Password: "NewBobPass2"},
	})
	if err != nil {
		t.Fatalf("ImportUsers password update failed: %v", err)
	}
	bobAfter, _ := users.GetByAccount(context.Background(), "bob")
	if bobAfter.AuthEpoch != 4 || users.updatePwHits != 1 || !password.Verify(bobAfter.Password, "NewBobPass2") {
		t.Fatalf("expected bob password & epoch update, got epoch=%d hits=%d", bobAfter.AuthEpoch, users.updatePwHits)
	}
	if !slices.Contains(bobAfter.SearchTokens, "测试组") {
		t.Fatalf("expected bob SearchTokens to retain department name when Department omitted: %+v", bobAfter.SearchTokens)
	}

	// Verify org.tree_updated Pub/Sub broadcast and Prometheus counter (1 new user only).
	if len(rdb.published) == 0 {
		t.Fatal("expected org.tree_updated broadcast on Redis Pub/Sub")
	}
	lastPub := rdb.published[len(rdb.published)-1]
	if lastPub.channel != events.OrgBroadcastPubSubChannel() {
		t.Fatalf("published channel = %q, want %q", lastPub.channel, events.OrgBroadcastPubSubChannel())
	}
	var env events.Envelope
	if err := json.Unmarshal([]byte(lastPub.payload), &env); err != nil || env.Type != events.TypeOrgTreeUpdated {
		t.Fatalf("unexpected published envelope: %s (%v)", lastPub.payload, err)
	}

	rr := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rr.Body.String(), "user_register_total 1") {
		t.Fatalf("expected user_register_total 1 in metrics output, got:\n%s", rr.Body.String())
	}
}

func TestImportUsersValidationErrors(t *testing.T) {
	users := newStubAdminUserStore()
	users.seed(&model.User{
		UserID:   "00000001",
		Account:  "existing",
		Nickname: "Existing",
		Password: mustHash(t, "Pass1234"),
		Status:   model.UserStatusActive,
	})
	svc := NewService(Options{
		Users:    users,
		Contacts: &stubAdminContactDB{},
		Redis:    newStubAdminRedis(),
	})

	cases := []struct {
		name string
		rows []xlsx.ImportUserRow
	}{
		{name: "empty_rows", rows: nil},
		{name: "blank_account", rows: []xlsx.ImportUserRow{{Account: "  ", Password: "Password1"}}},
		{name: "duplicate_account", rows: []xlsx.ImportUserRow{
			{Account: "dup", Password: "Password1"},
			{Account: "dup", Password: "Password2"},
		}},
		{name: "missing_password_new_user", rows: []xlsx.ImportUserRow{{Account: "new_u", Password: ""}}},
		{name: "short_password_new_user", rows: []xlsx.ImportUserRow{{Account: "new_u", Password: "123"}}},
		{name: "long_password_new_user", rows: []xlsx.ImportUserRow{{Account: "new_u", Password: strings.Repeat("a", 73)}}},
		{name: "short_password_existing_user", rows: []xlsx.ImportUserRow{{Account: "existing", Password: "123"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := svc.ImportUsers(context.Background(), tc.rows); !errs.IsCode(err, errs.ArgsError) {
				t.Fatalf("ImportUsers err=%v, want ArgsError (%d)", err, errs.ArgsError)
			}
		})
	}
}
