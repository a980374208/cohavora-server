// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contact

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

type stubContactDB struct {
	orgTreeMemberCounts           bool
	crossDepartmentProfileDetails *bool
	depts                         []*model.OrgDepartment
	members                       []*model.UserDepartmentMember
	empRecords                    []*model.OrgEmployeeRecord
	version                       int64
	memberVisibility              string
	singleDeptCalls               int
	batchDeptCalls                int

	relation       *model.ContactRelation
	rels           map[[2]string]*model.ContactRelation
	groups         map[string]*model.ContactGroup
	requests       []*model.ContactRequest
	request          *model.ContactRequest
	failOwner        string
	updatedEmpNick   string
	singleBlockCalls int
	batchBlockCalls  int
	lastBlockOwners  []string
}

func (s *stubContactDB) ListDepartments(_ context.Context) ([]*model.OrgDepartment, int64, error) {
	return s.depts, s.version, nil
}

func (s *stubContactDB) GetDepartment(_ context.Context, deptID string) (*model.OrgDepartment, error) {
	for _, d := range s.depts {
		if d.DeptID == deptID {
			return d, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubContactDB) UpsertDepartment(_ context.Context, _ *model.OrgDepartment) error {
	return nil
}

func (s *stubContactDB) EnsureDepartmentPath(_ context.Context, _ string) ([]*model.OrgDepartment, error) {
	return nil, nil
}

func (s *stubContactDB) SetUserDepartments(_ context.Context, _ string, _ []string, _ bool) error {
	return nil
}

func (s *stubContactDB) ListDepartmentMembers(_ context.Context, deptID string, _, _ int64) ([]*model.UserDepartmentMember, int64, error) {
	var out []*model.UserDepartmentMember
	for _, m := range s.members {
		if m.DeptID == deptID {
			out = append(out, m)
		}
	}
	return out, int64(len(out)), nil
}

func (s *stubContactDB) ListAllDepartmentMembers(_ context.Context) ([]*model.UserDepartmentMember, error) {
	return s.members, nil
}

func (s *stubContactDB) ListUserDepartments(_ context.Context, userID string) ([]*model.UserDepartmentMember, error) {
	s.singleDeptCalls++
	var out []*model.UserDepartmentMember
	for _, m := range s.members {
		if m.UserID == userID {
			out = append(out, m)
		}
	}
	return out, nil
}

func (s *stubContactDB) ListUsersDepartments(_ context.Context, userIDs []string) (map[string][]*model.UserDepartmentMember, error) {
	s.batchDeptCalls++
	set := make(map[string]struct{}, len(userIDs))
	for _, id := range userIDs {
		set[id] = struct{}{}
	}
	out := make(map[string][]*model.UserDepartmentMember, len(userIDs))
	for _, m := range s.members {
		if _, ok := set[m.UserID]; ok {
			out[m.UserID] = append(out[m.UserID], m)
		}
	}
	return out, nil
}

func (s *stubContactDB) ReplaceOrgSnapshot(_ context.Context, _ []*model.OrgDepartment, _ []*model.UserDepartmentMember, minVersion int64) (int64, error) {
	return minVersion, nil
}

func (s *stubContactDB) BumpOrgTreeVersion(_ context.Context, minVersion int64) (int64, error) {
	return minVersion, nil
}

func (s *stubContactDB) GetOrgTreeMemberCounts(_ context.Context) (bool, error) {
	return s.orgTreeMemberCounts, nil
}

func (s *stubContactDB) SetOrgTreeMemberCounts(_ context.Context, show bool) error {
	s.orgTreeMemberCounts = show
	return nil
}

func (s *stubContactDB) GetCrossDepartmentProfileDetails(_ context.Context) (bool, error) {
	return s.crossDepartmentProfileDetails == nil || *s.crossDepartmentProfileDetails, nil
}

func (s *stubContactDB) SetCrossDepartmentProfileDetails(_ context.Context, show bool) error {
	s.crossDepartmentProfileDetails = &show
	return nil
}

func (s *stubContactDB) GetOrgMemberVisibility(_ context.Context) (string, error) {
	return model.NormalizeOrgMemberVisibility(s.memberVisibility), nil
}

func (s *stubContactDB) SetOrgMemberVisibility(_ context.Context, visibility string) error {
	s.memberVisibility = model.NormalizeOrgMemberVisibility(visibility)
	return nil
}

func (s *stubContactDB) GetOrgCode(context.Context) (string, error)          { return "O00001", nil }
func (s *stubContactDB) EnsureOrgCode(_ context.Context) (string, error)     { return "O00001", nil }
func (s *stubContactDB) AllocateDeptCode(_ context.Context) (string, error)  { return "D00001", nil }
func (s *stubContactDB) AllocateEmployeeNo(_ context.Context) (string, error) { return "E00001", nil }
func (s *stubContactDB) CreateEmployeeRecord(_ context.Context, rec *model.OrgEmployeeRecord) error {
	s.empRecords = append(s.empRecords, rec)
	return nil
}

func (s *stubContactDB) UpdateActiveEmployeeRecord(_ context.Context, _, nickname, _ string, _ []string) error {
	s.updatedEmpNick = nickname
	return nil
}

func (s *stubContactDB) MarkEmployeeRecordRemoved(_ context.Context, _ string, _ int64, _, _, _ string, _ []string) (int64, error) {
	return 0, nil
}

func (s *stubContactDB) ListUserEmployeeRecords(_ context.Context, userID string) ([]*model.OrgEmployeeRecord, error) {
	var out []*model.OrgEmployeeRecord
	for _, r := range s.empRecords {
		if r.UserID == userID {
			out = append(out, r)
		}
	}
	return out, nil
}

func (s *stubContactDB) ListAllEmployeeRecords(_ context.Context) ([]*model.OrgEmployeeRecord, error) {
	return s.empRecords, nil
}

func (s *stubContactDB) ListRelations(_ context.Context, owner string, _ int64) ([]*model.ContactRelation, error) {
	if s.rels != nil {
		var out []*model.ContactRelation
		for k, r := range s.rels {
			if k[0] == owner && r != nil {
				out = append(out, r)
			}
		}
		return out, nil
	}
	if s.relation == nil || s.relation.OwnerUserID != owner {
		return nil, nil
	}
	return []*model.ContactRelation{s.relation}, nil
}

func (s *stubContactDB) GetRelation(_ context.Context, owner, target string) (*model.ContactRelation, error) {
	if s.rels != nil {
		if r, ok := s.rels[[2]string{owner, target}]; ok && r != nil {
			return r, nil
		}
		return nil, errs.ErrRecordNotFound
	}
	if s.relation != nil && s.relation.OwnerUserID == owner && s.relation.TargetUserID == target {
		return s.relation, nil
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubContactDB) EnsurePersonalContact(_ context.Context, owner, target string) (*model.ContactRelation, error) {
	if owner == s.failOwner {
		return nil, errs.ErrInternalServer
	}
	if s.rels == nil {
		s.rels = make(map[[2]string]*model.ContactRelation)
	}
	key := [2]string{owner, target}
	rel := s.rels[key]
	if rel == nil {
		rel = &model.ContactRelation{OwnerUserID: owner, TargetUserID: target}
		s.rels[key] = rel
	}
	rel.SourceType = model.ContactSourcePersonalAdd
	return rel, nil
}

func (s *stubContactDB) UpsertRelation(_ context.Context, r *model.ContactRelation) error {
	cp := *r
	if s.rels != nil {
		s.rels[[2]string{r.OwnerUserID, r.TargetUserID}] = &cp
		return nil
	}
	s.relation = &cp
	return nil
}

func (s *stubContactDB) RemoveRelation(_ context.Context, owner, target string) error {
	if s.rels != nil {
		delete(s.rels, [2]string{owner, target})
		return nil
	}
	if s.relation != nil && s.relation.OwnerUserID == owner && s.relation.TargetUserID == target {
		s.relation = nil
	}
	return nil
}

func (s *stubContactDB) IsBlocked(_ context.Context, owner, target string) (bool, error) {
	s.singleBlockCalls++
	rel, err := s.GetRelation(context.Background(), owner, target)
	if err != nil {
		return false, nil
	}
	return rel.IsBlocked, nil
}

func (s *stubContactDB) FindUsersBlockingViewer(_ context.Context, ownerIDs []string, viewerID string) (map[string]bool, error) {
	s.batchBlockCalls++
	s.lastBlockOwners = append([]string(nil), ownerIDs...)
	out := make(map[string]bool)
	for _, raw := range ownerIDs {
		owner := strings.TrimSpace(raw)
		if owner == "" || owner == viewerID {
			continue
		}
		rel, err := s.GetRelation(context.Background(), owner, viewerID)
		if err == nil && rel != nil && rel.IsBlocked {
			out[owner] = true
		}
	}
	return out, nil
}

func (s *stubContactDB) ListGroups(_ context.Context, owner string) ([]*model.ContactGroup, error) {
	var out []*model.ContactGroup
	for _, g := range s.groups {
		if g.OwnerUserID == owner {
			out = append(out, g)
		}
	}
	return out, nil
}

func (s *stubContactDB) UpsertGroup(_ context.Context, group *model.ContactGroup) error {
	if s.groups == nil {
		s.groups = make(map[string]*model.ContactGroup)
	}
	cp := *group
	s.groups[cp.GroupID] = &cp
	return nil
}

func (s *stubContactDB) DeleteGroup(_ context.Context, _, groupID string) error {
	delete(s.groups, groupID)
	return nil
}

func (s *stubContactDB) CreateRequest(_ context.Context, req *model.ContactRequest) error {
	cp := *req
	s.request = &cp
	s.requests = append(s.requests, &cp)
	return nil
}

func (s *stubContactDB) GetRequest(_ context.Context, id string) (*model.ContactRequest, error) {
	if s.request != nil && s.request.RequestID == id {
		cp := *s.request
		return &cp, nil
	}
	for _, r := range s.requests {
		if r.RequestID == id {
			cp := *r
			return &cp, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubContactDB) FindPendingRequest(_ context.Context, from, to string) (*model.ContactRequest, error) {
	if s.request != nil && s.request.FromUserID == from && s.request.ToUserID == to &&
		(s.request.Status == model.ContactRequestPending || s.request.Status == model.ContactRequestAccepting) {
		return s.GetRequest(context.Background(), s.request.RequestID)
	}
	return nil, nil
}

func (s *stubContactDB) UpdateRequestStatus(_ context.Context, id string, expected, status int32, handledAt int64) (bool, error) {
	if s.request == nil || s.request.RequestID != id || s.request.Status != expected {
		return false, nil
	}
	s.request.Status = status
	s.request.HandledAt = handledAt
	return true, nil
}

func (s *stubContactDB) ListRequests(_ context.Context, userID string, _ int64) ([]*model.ContactRequest, error) {
	var out []*model.ContactRequest
	for _, r := range s.requests {
		if r.FromUserID == userID || r.ToUserID == userID {
			out = append(out, r)
		}
	}
	return out, nil
}

type stubUserStore struct {
	users map[string]*model.User
}

func (s *stubUserStore) Create(_ context.Context, users []*model.User) error {
	for _, u := range users {
		s.users[u.UserID] = u
	}
	return nil
}

func (s *stubUserStore) FindByUserIDs(_ context.Context, ids []string) ([]*model.User, error) {
	var out []*model.User
	for _, id := range ids {
		if u, ok := s.users[id]; ok {
			out = append(out, u)
		}
	}
	return out, nil
}

func (s *stubUserStore) FindWithError(ctx context.Context, ids []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, ids)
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

func (s *stubUserStore) TakeByExactIdentifier(_ context.Context, keyword string) (*model.User, error) {
	for _, u := range s.users {
		if u.Account == keyword || u.EmployeeNo == keyword || (u.Email != "" && u.Email == keyword) {
			return u, nil
		}
	}
	return nil, errs.ErrRecordNotFound
}

func (s *stubUserStore) SearchByPrefix(_ context.Context, keyword, deptID string, restrictIDs []string, _, _ int64) ([]*model.User, int64, error) {
	var allowed map[string]struct{}
	if restrictIDs != nil {
		allowed = make(map[string]struct{}, len(restrictIDs))
		for _, id := range restrictIDs {
			allowed[id] = struct{}{}
		}
	}
	kw := strings.ToLower(strings.TrimSpace(keyword))
	var out []*model.User
	for _, u := range s.users {
		if allowed != nil {
			if _, ok := allowed[u.UserID]; !ok {
				continue
			}
		}
		if deptID != "" && !slices.Contains(u.PrimaryDeptIDs, deptID) {
			continue
		}
		if kw != "" && !strings.Contains(strings.ToLower(u.Account), kw) && !strings.Contains(strings.ToLower(u.Nickname), kw) {
			continue
		}
		out = append(out, u)
	}
	return out, int64(len(out)), nil
}

func (s *stubUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (s *stubUserStore) UpdateProfile(_ context.Context, userID, _ string, update map[string]any) error {
	u, ok := s.users[userID]
	if !ok {
		return errs.ErrRecordNotFound
	}
	if v, ok := update["nickname"].(string); ok {
		u.Nickname = v
	}
	if v, ok := update["email"].(string); ok {
		u.Email = v
	}
	if v, ok := update["phone"].(string); ok {
		u.Phone = v
	}
	if v, ok := update["signature"].(string); ok {
		u.Signature = v
	}
	if v, ok := update["avatar_url"].(string); ok {
		u.AvatarURL = v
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

func newTestContactService(t *testing.T, db *stubContactDB, users *stubUserStore) Service {
	t.Helper()
	svc, err := New(Dependencies{
		Users:    users,
		Contacts: db,
	})
	if err != nil {
		t.Fatalf("New contact service: %v", err)
	}
	return svc
}

func TestOrgTreeVisibilityAndDescendantMemberCounts(t *testing.T) {
	db := &stubContactDB{
		version:          1001,
		memberVisibility: model.OrgMemberVisibilityOwnDept,
		depts: []*model.OrgDepartment{
			{DeptID: "root", Name: "Root", AncestorPath: "/", Version: 1001},
			{DeptID: "branch", ParentID: "root", Name: "Branch", AncestorPath: "/root/", Version: 1001},
			{DeptID: "team", ParentID: "branch", Name: "Team", AncestorPath: "/root/branch/", Version: 1001},
			{DeptID: "other", ParentID: "branch", Name: "Other", AncestorPath: "/root/branch/", MemberVisibility: model.OrgMemberVisibilityAll, Version: 1001},
		},
		members: []*model.UserDepartmentMember{
			{DeptID: "team", UserID: "restricted"},
			{DeptID: "team", UserID: "colleague"},
			{DeptID: "other", UserID: "colleague"},
			{DeptID: "other", UserID: "unrestricted"},
			{DeptID: "branch", UserID: "manager"},
		},
	}
	svc := newTestContactService(t, db, &stubUserStore{users: map[string]*model.User{}})
	ctx := context.Background()

	// External user sees empty tree even if ClientVersion matches.
	extResp, err := svc.GetOrgTree(ctx, &dto.GetOrgTreeReq{OperatorUserID: "u-external", ClientVersion: 1001})
	if err != nil || len(extResp.Departments) != 0 || extResp.NotModified {
		t.Fatalf("expected empty non-modified response for external user, got %+v err=%v", extResp, err)
	}

	// Restricted member sees own branch only without counts when orgTreeMemberCounts=false.
	resTree, err := svc.GetOrgTree(ctx, &dto.GetOrgTreeReq{OperatorUserID: "restricted"})
	if err != nil || len(resTree.Departments) != 3 || resTree.Departments[0].DescendantMemberCount != nil ||
		resTree.MemberVisibility != model.OrgMemberVisibilityOwnDept {
		t.Fatalf("unexpected restricted tree without counts: %+v err=%v", resTree, err)
	}

	// Enable counts: restricted counts only visible own_dept members; unrestricted counts all visible descendants.
	db.orgTreeMemberCounts = true
	for _, tc := range []struct {
		userID string
		root   int
		branch int
		size   int
	}{{"restricted", 2, 2, 3}, {"unrestricted", 4, 3, 4}} {
		resp, err := svc.GetOrgTree(ctx, &dto.GetOrgTreeReq{OperatorUserID: tc.userID})
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Departments) != tc.size || resp.Departments[0].DescendantMemberCount == nil ||
			*resp.Departments[0].DescendantMemberCount != tc.root || resp.Departments[1].DescendantMemberCount == nil ||
			*resp.Departments[1].DescendantMemberCount != tc.branch || resp.Departments[2].DescendantMemberCount != nil {
			t.Fatalf("unexpected descendant member counts for %s: %+v", tc.userID, resp.Departments)
		}
	}

	// Parent restriction overrides org default=all.
	db.memberVisibility = model.OrgMemberVisibilityAll
	db.depts[1].MemberVisibility = model.OrgMemberVisibilityOwnDept // branch
	inherited, err := svc.GetDeptMembers(ctx, &dto.GetDeptMembersReq{OperatorUserID: "restricted", DeptID: "other"})
	if err != nil || !inherited.Restricted || inherited.Total != 0 {
		t.Fatalf("expected inherited parent restriction on other dept, got %+v err=%v", inherited, err)
	}
}

func TestOrgHistoryPrivacyAndSearchTokensUpdate(t *testing.T) {
	db := &stubContactDB{
		depts: []*model.OrgDepartment{{DeptID: "dept_rd", Name: "研发部"}},
		members: []*model.UserDepartmentMember{
			{DeptID: "dept_rd", UserID: "u-a"},
			{DeptID: "dept_rd", UserID: "u-b"},
		},
		empRecords: []*model.OrgEmployeeRecord{
			{
				RecordID:      "rec_1",
				OrgCode:       "O00001",
				EmployeeNo:    "E00001",
				UserID:        "u-a",
				Status:        model.OrgEmployeeStatusRemoved,
				JoinedAt:      100,
				RemovedAt:     200,
				RemovedReason: "离职归档",
			},
		},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"u-a": {UserID: "u-a", Account: "10000", Nickname: "张三", EmployeeNo: "E00001", JobTitle: "工程师", PrimaryDeptIDs: []string{"dept_rd"}},
			"u-b": {UserID: "u-b", Account: "10001", Nickname: "Bob"},
		},
	}
	svc := newTestContactService(t, db, users)
	ctx := context.Background()

	// Self sees OrgHistory + RemovedReason.
	selfResp, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "u-a", TargetUserID: "u-a"})
	if err != nil || len(selfResp.OrgHistory) != 1 || selfResp.OrgHistory[0].RemovedReason != "离职归档" {
		t.Fatalf("expected self orgHistory visible, got %+v err=%v", selfResp, err)
	}

	// Peer MUST NOT see OrgHistory.
	peerResp, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "u-b", TargetUserID: "u-a"})
	if err != nil || len(peerResp.OrgHistory) != 0 || peerResp.Profile.EmployeeNo != "E00001" {
		t.Fatalf("peer profile leaked orgHistory or lost employeeNo: %+v err=%v", peerResp, err)
	}

	// UpdateUserProfile updates nickname/email/phone/signature, rebuilds search_tokens (with CJK suffix + dept name, never userID), and updates active employee record.
	nick, email, phone, sig := "李小龙", "bruce@example.com", "13800138000", "Hello"
	updResp, err := svc.UpdateUserProfile(ctx, &dto.UpdateUserProfileReq{
		UserID: "u-a", Nickname: &nick, Email: &email, Phone: &phone, Signature: &sig,
	})
	if err != nil {
		t.Fatalf("UpdateUserProfile failed: %v", err)
	}
	if updResp.Profile.Nickname != nick || updResp.Profile.Email != email || db.updatedEmpNick != nick {
		t.Fatalf("unexpected profile or employee record update: resp=%+v empNick=%q", updResp, db.updatedEmpNick)
	}
	toks := users.users["u-a"].SearchTokens
	if !slices.Contains(toks, "小龙") || !slices.Contains(toks, "龙") || !slices.Contains(toks, "研发部") || slices.Contains(toks, "u-a") {
		t.Fatalf("unexpected rebuilt search_tokens: %v", toks)
	}
}

func TestCrossDeptPrivacyAndContactRequestCASAndBlocking(t *testing.T) {
	showWork := false
	db := &stubContactDB{
		crossDepartmentProfileDetails: &showWork,
		memberVisibility:              model.OrgMemberVisibilityOwnDept,
		depts: []*model.OrgDepartment{
			{DeptID: "same", Name: "Same"},
			{DeptID: "different", Name: "Diff"},
		},
		members: []*model.UserDepartmentMember{
			{DeptID: "same", UserID: "sender"},
			{DeptID: "different", UserID: "recipient"},
		},
		rels: map[[2]string]*model.ContactRelation{},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"sender":    {UserID: "sender", Account: "s_acc", Email: "sender@example.invalid", EmployeeNo: "S1", PrimaryDeptIDs: []string{"same"}},
			"recipient": {UserID: "recipient", Account: "r_acc", Email: "recipient@example.invalid", EmployeeNo: "R1", PrimaryDeptIDs: []string{"different"}},
		},
	}
	svc := newTestContactService(t, db, users)
	ctx := context.Background()

	// Cross-dept profile hides work details & private contact details before acceptance.
	beforeProf, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "sender", TargetUserID: "recipient"})
	if err != nil || beforeProf.Profile.EmployeeNo != "" || beforeProf.Profile.Email != "" || len(beforeProf.Profile.PrimaryDeptIDs) != 0 {
		t.Fatalf("expected restricted cross-dept identity only before contact acceptance, got %+v err=%v", beforeProf, err)
	}

	// Send contact request + reuse existing pending request.
	sent, err := svc.SendContactRequest(ctx, &dto.SendContactRequestReq{FromUserID: "sender", ToUserID: "recipient", Greeting: "hi"})
	if err != nil || sent.Request == nil || sent.Request.Status != model.ContactRequestPending {
		t.Fatalf("SendContactRequest failed: %+v err=%v", sent, err)
	}
	repeated, err := svc.SendContactRequest(ctx, &dto.SendContactRequestReq{FromUserID: "sender", ToUserID: "recipient"})
	if err != nil || repeated.Request.RequestID != sent.Request.RequestID {
		t.Fatalf("expected duplicate send to reuse pending request: %+v err=%v", repeated, err)
	}

	// Sender cannot accept own request.
	if _, err := svc.HandleContactRequest(ctx, &dto.HandleContactRequestReq{
		OperatorUserID: "sender", RequestID: sent.Request.RequestID, Accept: true,
	}); err == nil {
		t.Fatal("sender accepted own request")
	}

	// CAS failure during EnsurePersonalContact leaves request in ContactRequestAccepting (not Accepted) so retry recovers cleanly.
	db.failOwner = "sender"
	if _, err := svc.HandleContactRequest(ctx, &dto.HandleContactRequestReq{
		OperatorUserID: "recipient", RequestID: sent.Request.RequestID, Accept: true,
	}); err == nil || db.request.Status == model.ContactRequestAccepted {
		t.Fatalf("expected failure before acceptance persisted, status=%d err=%v", db.request.Status, err)
	}

	// Retry succeeds and establishes bidirectional contacts.
	db.failOwner = ""
	accepted, err := svc.HandleContactRequest(ctx, &dto.HandleContactRequestReq{
		OperatorUserID: "recipient", RequestID: sent.Request.RequestID, Accept: true,
	})
	if err != nil || accepted.Request.Status != model.ContactRequestAccepted ||
		db.rels[[2]string{"sender", "recipient"}] == nil || db.rels[[2]string{"recipient", "sender"}] == nil {
		t.Fatalf("retry acceptance failed: %+v err=%v", accepted, err)
	}

	// Already handled request rejects second attempt.
	if _, err := svc.HandleContactRequest(ctx, &dto.HandleContactRequestReq{
		OperatorUserID: "recipient", RequestID: sent.Request.RequestID, Accept: false,
	}); !errs.IsCode(err, errs.ContactRequestAlreadyHandledError) {
		t.Fatalf("expected ContactRequestAlreadyHandledError, got %v", err)
	}

	// After acceptance, personal contact reveals Email while still hiding cross-dept EmployeeNo.
	afterProf, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "sender", TargetUserID: "recipient"})
	if err != nil || afterProf.Profile.Email != "recipient@example.invalid" || afterProf.Profile.EmployeeNo != "" {
		t.Fatalf("expected personal contact email visible & cross-dept employeeNo hidden, got %+v err=%v", afterProf, err)
	}

	// Block enforcement: block target, check CheckBlocked, and reject blocked friend request.
	block := true
	if _, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID: "recipient", TargetUserID: "sender", IsBlocked: &block,
	}); err != nil {
		t.Fatalf("block failed: %v", err)
	}
	blkResp, err := svc.CheckBlocked(ctx, &dto.CheckBlockedReq{OwnerUserID: "recipient", TargetUserID: "sender"})
	if err != nil || !blkResp.Blocked {
		t.Fatalf("expected CheckBlocked=true, got %+v err=%v", blkResp, err)
	}
	if _, err := svc.SendContactRequest(ctx, &dto.SendContactRequestReq{
		FromUserID: "sender", ToUserID: "recipient",
	}); !errs.IsCode(err, errs.ContactBlockedError) {
		t.Fatalf("expected ContactBlockedError, got %v", err)
	}
}

func TestRestrictedSearchAndBlockOnlyGuardsAndBatchRequests(t *testing.T) {
	showWork := false
	db := &stubContactDB{
		crossDepartmentProfileDetails: &showWork,
		memberVisibility:              model.OrgMemberVisibilityOwnDept,
		depts: []*model.OrgDepartment{
			{DeptID: "dept_a", Name: "Dept A"},
			{DeptID: "dept_b", Name: "Dept B"},
		},
		members: []*model.UserDepartmentMember{
			{UserID: "me", DeptID: "dept_a"},
			{UserID: "friend", DeptID: "dept_b"},
			{UserID: "blocked_only", DeptID: "dept_b"},
			{UserID: "stranger", DeptID: "dept_b"},
		},
		rels: map[[2]string]*model.ContactRelation{
			{"me", "friend"}:       {OwnerUserID: "me", TargetUserID: "friend", SourceType: model.ContactSourcePersonalAdd},
			{"me", "blocked_only"}: {OwnerUserID: "me", TargetUserID: "blocked_only", SourceType: model.ContactSourceBlockOnly, IsBlocked: true},
		},
		requests: []*model.ContactRequest{
			{RequestID: "req_acc", FromUserID: "friend", ToUserID: "me", Status: model.ContactRequestAccepted},
			{RequestID: "req_pend", FromUserID: "stranger", ToUserID: "me", Status: model.ContactRequestPending},
		},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"me":           {UserID: "me", Account: "me_acc", Nickname: "Me", PrimaryDeptIDs: []string{"dept_a"}},
			"friend":       {UserID: "friend", Account: "peer_friend", Nickname: "Peer Friend", EmployeeNo: "E10", JobTitle: "Eng", Email: "f@example.invalid", Phone: "111", PrimaryDeptIDs: []string{"dept_b"}},
			"blocked_only": {UserID: "blocked_only", Account: "peer_block_only", Nickname: "Peer BlockOnly", Email: "bo@example.invalid", PrimaryDeptIDs: []string{"dept_b"}},
			"stranger":     {UserID: "stranger", Account: "peer_stranger", Nickname: "Peer Stranger", EmployeeNo: "E20", JobTitle: "PM", Email: "s@example.invalid", Phone: "222", PrimaryDeptIDs: []string{"dept_b"}},
		},
	}
	svc := newTestContactService(t, db, users)
	ctx := context.Background()

	// 1. Restricted SearchDirectory(scope="all") includes accepted friend, excludes blocked_only & stranger.
	searchResp, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{
		OperatorUserID: "me", Scope: "all", Keyword: "peer_",
	})
	if err != nil || len(searchResp.Users) != 1 || searchResp.Users[0].UserID != "friend" {
		t.Fatalf("expected only accepted friend, got %+v err=%v", searchResp, err)
	}
	if searchResp.Users[0].Email != "f@example.invalid" || searchResp.Users[0].EmployeeNo != "" {
		t.Fatalf("unexpected friend projection: %+v", searchResp.Users[0])
	}

	// 2. Exact discovery finds stranger with identity only.
	exactResp, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{
		OperatorUserID: "me", Scope: "exact", Keyword: "peer_stranger",
	})
	if err != nil || len(exactResp.Users) != 1 || exactResp.Users[0].Email != "" || exactResp.Users[0].EmployeeNo != "" {
		t.Fatalf("expected identity-only exact match, got %+v err=%v", exactResp, err)
	}

	// 3. UpsertContactRelation on BlockOnly rejects favorite/remark/groupIDs; unblocking removes relation.
	fav := true
	if _, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID: "me", TargetUserID: "blocked_only", IsFavorite: &fav,
	}); !errs.IsCode(err, errs.ContactNotFoundError) {
		t.Fatalf("expected ContactNotFoundError on BlockOnly favorite, got %v", err)
	}
	unblock := false
	if _, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID: "me", TargetUserID: "blocked_only", IsBlocked: &unblock,
	}); err != nil {
		t.Fatalf("unblock BlockOnly failed: %v", err)
	}
	if _, err := db.GetRelation(ctx, "me", "blocked_only"); !errs.IsCode(err, errs.RecordNotFoundError) {
		t.Fatalf("expected BlockOnly relation removed after unblock, got err=%v", err)
	}

	// 4. ListContactRequests batches dept queries without N+1.
	db.singleDeptCalls = 0
	db.batchDeptCalls = 0
	reqResp, err := svc.ListContactRequests(ctx, &dto.ListContactRequestsReq{UserID: "me"})
	if err != nil || len(reqResp.Requests) != 2 || reqResp.PendingCount != 1 {
		t.Fatalf("unexpected ListContactRequests resp: %+v err=%v", reqResp, err)
	}
	if db.singleDeptCalls != 1 || db.batchDeptCalls != 1 {
		t.Fatalf("expected 1 viewer lookup + 1 batched dept lookup, got single=%d batch=%d", db.singleDeptCalls, db.batchDeptCalls)
	}

	// 5. ManageContactGroup create/rename/delete lifecycle.
	created, err := svc.ManageContactGroup(ctx, &dto.ManageContactGroupReq{
		OwnerUserID: "me", Action: "create", Name: "VIP", SortOrder: 1,
	})
	if err != nil || created.Group == nil || len(created.Groups) != 1 {
		t.Fatalf("create group failed: %+v err=%v", created, err)
	}
	renamed, err := svc.ManageContactGroup(ctx, &dto.ManageContactGroupReq{
		OwnerUserID: "me", Action: "rename", GroupID: created.Group.GroupID, Name: "Core", SortOrder: 2,
	})
	if err != nil || renamed.Group.Name != "Core" {
		t.Fatalf("rename group failed: %+v err=%v", renamed, err)
	}
	deleted, err := svc.ManageContactGroup(ctx, &dto.ManageContactGroupReq{
		OwnerUserID: "me", Action: "delete", GroupID: created.Group.GroupID,
	})
	if err != nil || len(deleted.Groups) != 0 {
		t.Fatalf("delete group failed: %+v err=%v", deleted, err)
	}
}

func TestFilterWatchablePresenceTargets(t *testing.T) {
	ctx := context.Background()

	// 1. With org tree & own_dept visibility: allows self, non-blocked personal_add, same-dept colleague;
	// denies blocked personal_add, cross-dept stranger, and external (non-org) stranger.
	db := &stubContactDB{
		memberVisibility: model.OrgMemberVisibilityOwnDept,
		depts: []*model.OrgDepartment{
			{DeptID: "dept_a", Name: "Dept A"},
			{DeptID: "dept_b", Name: "Dept B"},
		},
		members: []*model.UserDepartmentMember{
			{UserID: "me", DeptID: "dept_a"},
			{UserID: "same_dept", DeptID: "dept_a"},
			{UserID: "other_dept", DeptID: "dept_b"},
			{UserID: "blocked_colleague", DeptID: "dept_a"},
		},
		rels: map[[2]string]*model.ContactRelation{
			{"me", "friend"}:            {OwnerUserID: "me", TargetUserID: "friend", SourceType: model.ContactSourcePersonalAdd},
			{"me", "blocked_friend"}:    {OwnerUserID: "me", TargetUserID: "blocked_friend", SourceType: model.ContactSourcePersonalAdd, IsBlocked: true},
			{"me", "blocked_colleague"}: {OwnerUserID: "me", TargetUserID: "blocked_colleague", SourceType: model.ContactSourceBlockOnly, IsBlocked: true},
		},
	}
	svc := newTestContactService(t, db, &stubUserStore{})
	targets := []string{"me", "friend", "blocked_friend", "same_dept", "other_dept", "blocked_colleague", "external"}
	allowed, err := svc.FilterWatchablePresenceTargets(ctx, "me", targets)
	if err != nil {
		t.Fatalf("FilterWatchablePresenceTargets own_dept failed: %v", err)
	}
	for _, want := range []string{"me", "friend", "same_dept"} {
		if _, ok := allowed[want]; !ok {
			t.Fatalf("expected %q allowed in own_dept mode, got %+v", want, allowed)
		}
	}
	for _, deny := range []string{"blocked_friend", "other_dept", "blocked_colleague", "external"} {
		if _, ok := allowed[deny]; ok {
			t.Fatalf("expected %q denied in own_dept mode, got %+v", deny, allowed)
		}
	}

	// 2. Switching org visibility to all permits other_dept org colleague while still denying blocked & external.
	db.memberVisibility = model.OrgMemberVisibilityAll
	allowedAll, err := svc.FilterWatchablePresenceTargets(ctx, "me", targets)
	if err != nil {
		t.Fatalf("FilterWatchablePresenceTargets all failed: %v", err)
	}
	if _, ok := allowedAll["other_dept"]; !ok {
		t.Fatalf("expected other_dept allowed in all-org mode, got %+v", allowedAll)
	}
	if _, ok := allowedAll["external"]; ok {
		t.Fatalf("expected external user still denied in all-org mode, got %+v", allowedAll)
	}
	if _, ok := allowedAll["blocked_colleague"]; ok {
		t.Fatalf("expected blocked_colleague denied in all-org mode, got %+v", allowedAll)
	}

	// 3. External viewer (!hasOrg) cannot watch org members even in all-org visibility mode.
	extAllowed, err := svc.FilterWatchablePresenceTargets(ctx, "external", []string{"external", "me", "same_dept"})
	if err != nil {
		t.Fatalf("FilterWatchablePresenceTargets external viewer failed: %v", err)
	}
	if len(extAllowed) != 1 {
		t.Fatalf("expected external viewer to watch only self, got %+v", extAllowed)
	}

	// 4. Empty org tree (len(depts) == 0) denies strangers even when visibility == all.
	dbEmpty := &stubContactDB{
		memberVisibility: model.OrgMemberVisibilityAll,
		depts:            nil,
		rels: map[[2]string]*model.ContactRelation{
			{"me", "friend"}: {OwnerUserID: "me", TargetUserID: "friend", SourceType: model.ContactSourcePersonalAdd},
		},
	}
	svcEmpty := newTestContactService(t, dbEmpty, &stubUserStore{})
	emptyAllowed, err := svcEmpty.FilterWatchablePresenceTargets(ctx, "me", []string{"me", "friend", "stranger"})
	if err != nil {
		t.Fatalf("FilterWatchablePresenceTargets empty org failed: %v", err)
	}
	if _, ok := emptyAllowed["stranger"]; ok {
		t.Fatalf("expected stranger denied when org tree empty, got %+v", emptyAllowed)
	}
	if _, ok := emptyAllowed["friend"]; !ok {
		t.Fatalf("expected personal_add friend allowed when org tree empty, got %+v", emptyAllowed)
	}
}

func TestExternalUserDirectoryIsolationAndBatchPublicInfoMinimization(t *testing.T) {
	showWork := true
	db := &stubContactDB{
		crossDepartmentProfileDetails: &showWork,
		memberVisibility:              model.OrgMemberVisibilityAll,
		depts: []*model.OrgDepartment{
			{DeptID: "dept_a", Name: "Dept A"},
			{DeptID: "dept_b", Name: "Dept B"},
		},
		members: []*model.UserDepartmentMember{
			{DeptID: "dept_a", UserID: "org_a"},
			{DeptID: "dept_b", UserID: "org_b"},
		},
		rels: map[[2]string]*model.ContactRelation{
			{"org_a", "blocked_friend"}: {OwnerUserID: "org_a", TargetUserID: "blocked_friend", SourceType: model.ContactSourcePersonalAdd},
			{"blocked_friend", "org_a"}: {OwnerUserID: "blocked_friend", TargetUserID: "org_a", SourceType: model.ContactSourcePersonalAdd, IsBlocked: true},
		},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"org_a":          {UserID: "org_a", Account: "org_a_acc", Nickname: "Org Alpha", EmployeeNo: "E100", JobTitle: "Eng", Email: "orga@example.invalid", Phone: "13800001000", Signature: "OrgA", AvatarURL: "https://cdn.example/a.png", PrimaryDeptIDs: []string{"dept_a"}, Status: model.UserStatusActive},
			"org_b":          {UserID: "org_b", Account: "org_b_acc", Nickname: "Org Beta", EmployeeNo: "E200", JobTitle: "PM", Email: "orgb@example.invalid", Phone: "13800002000", Signature: "OrgB", AvatarURL: "https://cdn.example/b.png", PrimaryDeptIDs: []string{"dept_b"}, Status: model.UserStatusActive},
			"ext_stranger":   {UserID: "ext_stranger", Account: "ext_acc", Nickname: "Ext User", Email: "ext@example.invalid", Phone: "13900009999", Signature: "PrivateSig", AvatarURL: "https://cdn.example/ext.png", Status: model.UserStatusActive},
			"blocked_friend": {UserID: "blocked_friend", Account: "blk_acc", Nickname: "Blocked Friend", Email: "blk@example.invalid", Phone: "13900008888", Signature: "BlkSig", Status: model.UserStatusActive},
			"disabled_user":  {UserID: "disabled_user", Account: "dis_acc", Nickname: "Disabled", Email: "dis@example.invalid", Status: model.UserStatusDisabled},
		},
	}
	svc := newTestContactService(t, db, users)
	ctx := context.Background()

	// 1. External non-org user cannot enumerate org directory via scope=org, deptID, or scope=all prefix search.
	orgSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "ext_stranger", Scope: "org", Keyword: "org"})
	if err != nil || len(orgSearch.Users) != 0 {
		t.Fatalf("external user leaked org directory on scope=org: %+v err=%v", orgSearch, err)
	}
	deptSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "ext_stranger", Scope: "all", DeptID: "dept_a", Keyword: "org"})
	if err != nil || len(deptSearch.Users) != 0 {
		t.Fatalf("external user leaked org directory with deptID filter: %+v err=%v", deptSearch, err)
	}
	allSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "ext_stranger", Scope: "all", Keyword: "org"})
	if err != nil || len(allSearch.Users) != 0 {
		t.Fatalf("external user prefix-enumerated org users on scope=all: %+v err=%v", allSearch, err)
	}

	// 2. External user inspecting org user via GetUserProfile or exact search gets directoryIdentity only (no Email/Phone/EmployeeNo/Depts).
	extViewOrg, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "ext_stranger", TargetUserID: "org_a"})
	if err != nil {
		t.Fatalf("GetUserProfile ext->org failed: %v", err)
	}
	if extViewOrg.Profile.Email != "" || extViewOrg.Profile.Phone != "" || extViewOrg.Profile.EmployeeNo != "" ||
		extViewOrg.Profile.JobTitle != "" || extViewOrg.Profile.Signature != "" || len(extViewOrg.Profile.PrimaryDeptIDs) != 0 {
		t.Fatalf("external viewer leaked internal employee PII/org info: %+v", extViewOrg.Profile)
	}

	// 3. Unrestricted org member cannot prefix-enumerate unaccepted external users and cannot read their Email/Phone.
	orgScopeSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "org_a", Scope: "org", Keyword: "ext"})
	if err != nil || len(orgScopeSearch.Users) != 0 {
		t.Fatalf("org scope search leaked external user: %+v err=%v", orgScopeSearch, err)
	}
	orgAllSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "org_a", Scope: "all", Keyword: "ext"})
	if err != nil || len(orgAllSearch.Users) != 0 {
		t.Fatalf("org all prefix search leaked unaccepted external user: %+v err=%v", orgAllSearch, err)
	}
	orgViewExt, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "org_a", TargetUserID: "ext_stranger"})
	if err != nil {
		t.Fatalf("GetUserProfile org->ext failed: %v", err)
	}
	if orgViewExt.Profile.Email != "" || orgViewExt.Profile.Phone != "" || orgViewExt.Profile.Signature != "" {
		t.Fatalf("org member leaked unaccepted external user's private PII: %+v", orgViewExt.Profile)
	}

	// 4. Blocked by target prevents GetUserProfile, SearchDirectory, and SyncContactSnapshot from revealing personal Email/Phone/Signature.
	blkProf, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "org_a", TargetUserID: "blocked_friend"})
	if err != nil {
		t.Fatalf("GetUserProfile blocked failed: %v", err)
	}
	if blkProf.Profile.Email != "" || blkProf.Profile.Phone != "" || blkProf.Profile.Signature != "" {
		t.Fatalf("blocked user leaked Email/Phone/Signature: %+v", blkProf.Profile)
	}
	blkContactsSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "org_a", Scope: "contacts", Keyword: "Blocked"})
	if err != nil {
		t.Fatalf("SearchDirectory contacts blocked failed: %v", err)
	}
	for _, u := range blkContactsSearch.Users {
		if u.UserID == "blocked_friend" && (u.Email != "" || u.Phone != "" || u.Signature != "") {
			t.Fatalf("SearchDirectory(contacts) leaked blocked friend PII: %+v", u)
		}
	}
	blkAllSearch, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "org_a", Scope: "all", Keyword: "Blocked"})
	if err != nil {
		t.Fatalf("SearchDirectory all blocked failed: %v", err)
	}
	for _, u := range blkAllSearch.Users {
		if u.UserID == "blocked_friend" && (u.Email != "" || u.Phone != "" || u.Signature != "") {
			t.Fatalf("SearchDirectory(all) leaked blocked friend PII: %+v", u)
		}
	}
	blkSnap, err := svc.SyncContactSnapshot(ctx, &dto.SyncContactSnapshotReq{UserID: "org_a"})
	if err != nil {
		t.Fatalf("SyncContactSnapshot blocked failed: %v", err)
	}
	for _, rel := range blkSnap.Contacts {
		if rel.TargetUserID == "blocked_friend" && rel.Profile != nil && (rel.Profile.Email != "" || rel.Profile.Phone != "" || rel.Profile.Signature != "") {
			t.Fatalf("SyncContactSnapshot leaked blocked friend PII: %+v", rel.Profile)
		}
	}

	// 5. Batch ProjectPublicUsersInfo minimizes strangers, omits Email/Phone/Status for peers, omits disabled users, and scopes cross-dept under own_dept.
	allUsers := []*model.User{
		users.users["org_a"],
		users.users["org_b"],
		users.users["ext_stranger"],
		users.users["disabled_user"],
	}
	projected, err := svc.ProjectPublicUsersInfo(ctx, "org_a", allUsers)
	if err != nil {
		t.Fatalf("ProjectPublicUsersInfo failed: %v", err)
	}
	if _, exists := projected["disabled_user"]; exists {
		t.Fatal("disabled non-self user must be omitted from batch public info")
	}
	if selfInfo := projected["org_a"]; selfInfo == nil || selfInfo.Account != "org_a_acc" || selfInfo.EmployeeNo != "E100" || selfInfo.Email != "" || selfInfo.Phone != "" {
		t.Fatalf("unexpected self batch projection: %+v", selfInfo)
	}
	if colInfo := projected["org_b"]; colInfo == nil || colInfo.Account != "org_b_acc" || colInfo.EmployeeNo != "E200" || colInfo.Email != "" || colInfo.Phone != "" || colInfo.Status != 0 {
		t.Fatalf("unexpected colleague batch projection: %+v", colInfo)
	}
	if extInfo := projected["ext_stranger"]; extInfo == nil || extInfo.Nickname != "Ext User" || extInfo.Account != "" || extInfo.Email != "" || extInfo.Phone != "" || extInfo.Signature != "" || extInfo.Status != 0 {
		t.Fatalf("stranger batch projection over-exposed fields: %+v", extInfo)
	}

	// Under own_dept restriction, cross-dept colleague is minimized to display identity only.
	db.memberVisibility = model.OrgMemberVisibilityOwnDept
	restrictedProj, err := svc.ProjectPublicUsersInfo(ctx, "org_a", []*model.User{users.users["org_b"]})
	if err != nil {
		t.Fatalf("ProjectPublicUsersInfo restricted failed: %v", err)
	}
	if colInfo := restrictedProj["org_b"]; colInfo == nil || colInfo.Nickname != "Org Beta" || colInfo.Account != "" || colInfo.EmployeeNo != "" || colInfo.Email != "" || colInfo.Signature != "" {
		t.Fatalf("restricted cross-dept batch projection leaked fields: %+v", colInfo)
	}
}

func TestReverseBlockAndBatchBlockQueriesEliminateNPlusOne(t *testing.T) {
	ctx := context.Background()
	db := &stubContactDB{
		memberVisibility: model.OrgMemberVisibilityAll,
		depts: []*model.OrgDepartment{
			{DeptID: "dept_a", Name: "Dept A"},
		},
		members: []*model.UserDepartmentMember{
			{DeptID: "dept_a", UserID: "viewer"},
			{DeptID: "dept_a", UserID: "col_ok"},
			{DeptID: "dept_a", UserID: "col_blk_me"},
		},
		rels: map[[2]string]*model.ContactRelation{
			{"viewer", "friend_ok"}:     {OwnerUserID: "viewer", TargetUserID: "friend_ok", SourceType: model.ContactSourcePersonalAdd},
			{"viewer", "friend_blk_me"}: {OwnerUserID: "viewer", TargetUserID: "friend_blk_me", SourceType: model.ContactSourcePersonalAdd},
			{"viewer", "i_blk_friend"}:  {OwnerUserID: "viewer", TargetUserID: "i_blk_friend", SourceType: model.ContactSourcePersonalAdd, IsBlocked: true},
			{"friend_blk_me", "viewer"}: {OwnerUserID: "friend_blk_me", TargetUserID: "viewer", SourceType: model.ContactSourceBlockOnly, IsBlocked: true},
			{"col_blk_me", "viewer"}:    {OwnerUserID: "col_blk_me", TargetUserID: "viewer", SourceType: model.ContactSourceBlockOnly, IsBlocked: true},
		},
		requests: []*model.ContactRequest{
			{RequestID: "req_1", FromUserID: "friend_blk_me", ToUserID: "viewer", Status: model.ContactRequestPending},
			{RequestID: "req_2", FromUserID: "i_blk_friend", ToUserID: "viewer", Status: model.ContactRequestPending},
			{RequestID: "req_3", FromUserID: "friend_ok", ToUserID: "viewer", Status: model.ContactRequestPending},
		},
	}
	users := &stubUserStore{
		users: map[string]*model.User{
			"viewer":        {UserID: "viewer", Account: "viewer", Nickname: "Viewer", PrimaryDeptIDs: []string{"dept_a"}, Status: model.UserStatusActive},
			"friend_ok":     {UserID: "friend_ok", Account: "f_ok", Nickname: "Friend OK", Email: "ok@example.invalid", Phone: "13800000001", Signature: "OkSig", Status: model.UserStatusActive},
			"friend_blk_me": {UserID: "friend_blk_me", Account: "f_blk", Nickname: "Friend Blk", Email: "fblk@example.invalid", Phone: "13800000002", Signature: "BlkSig", Status: model.UserStatusActive},
			"i_blk_friend":  {UserID: "i_blk_friend", Account: "i_blk", Nickname: "I Blk", Email: "iblk@example.invalid", Phone: "13800000003", Signature: "IBlkSig", Status: model.UserStatusActive},
			"col_ok":        {UserID: "col_ok", Account: "c_ok", Nickname: "Col OK", PrimaryDeptIDs: []string{"dept_a"}, Status: model.UserStatusActive},
			"col_blk_me":    {UserID: "col_blk_me", Account: "c_blk", Nickname: "Col Blk", PrimaryDeptIDs: []string{"dept_a"}, Status: model.UserStatusActive},
		},
	}
	svc := newTestContactService(t, db, users)

	// 1. FilterWatchablePresenceTargets excludes both personal contact and org colleague who blocked viewer in a single batch query.
	db.singleBlockCalls, db.batchBlockCalls = 0, 0
	allowed, err := svc.FilterWatchablePresenceTargets(ctx, "viewer", []string{"viewer", "friend_ok", "friend_blk_me", "i_blk_friend", "col_ok", "col_blk_me"})
	if err != nil {
		t.Fatalf("FilterWatchablePresenceTargets failed: %v", err)
	}
	if db.singleBlockCalls != 0 || db.batchBlockCalls != 1 {
		t.Fatalf("FilterWatchablePresenceTargets calls: single=%d batch=%d, want single=0 batch=1", db.singleBlockCalls, db.batchBlockCalls)
	}
	for _, allow := range []string{"viewer", "friend_ok", "col_ok"} {
		if _, ok := allowed[allow]; !ok {
			t.Fatalf("expected %q allowed, got %+v", allow, allowed)
		}
	}
	for _, deny := range []string{"friend_blk_me", "i_blk_friend", "col_blk_me"} {
		if _, ok := allowed[deny]; ok {
			t.Fatalf("expected %q denied, got %+v", deny, allowed)
		}
	}

	// 2. ListContactRequests masks PII for both viewer-blocked and reverse-blocked peers in a single batch query.
	db.singleBlockCalls, db.batchBlockCalls = 0, 0
	reqResp, err := svc.ListContactRequests(ctx, &dto.ListContactRequestsReq{UserID: "viewer"})
	if err != nil {
		t.Fatalf("ListContactRequests failed: %v", err)
	}
	if db.singleBlockCalls != 0 || db.batchBlockCalls != 1 {
		t.Fatalf("ListContactRequests calls: single=%d batch=%d, want single=0 batch=1", db.singleBlockCalls, db.batchBlockCalls)
	}
	for _, r := range reqResp.Requests {
		switch r.FromUserID {
		case "friend_ok":
			if r.FromProfile == nil || r.FromProfile.Email != "ok@example.invalid" {
				t.Fatalf("expected unblocked friend PII visible in ListContactRequests, got %+v", r.FromProfile)
			}
		case "friend_blk_me", "i_blk_friend":
			if r.FromProfile != nil && (r.FromProfile.Email != "" || r.FromProfile.Phone != "" || r.FromProfile.Signature != "") {
				t.Fatalf("ListContactRequests leaked blocked peer PII for %s: %+v", r.FromUserID, r.FromProfile)
			}
		}
	}

	// 3. UpsertContactRelation masks PII when peer blocked viewer or viewer sets IsBlocked=true.
	remark := "Updated"
	upRev, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "viewer",
		TargetUserID: "friend_blk_me",
		Remark:       &remark,
	})
	if err != nil {
		t.Fatalf("UpsertContactRelation reverse-blocked failed: %v", err)
	}
	if upRev.Relation.Profile != nil && (upRev.Relation.Profile.Email != "" || upRev.Relation.Profile.Phone != "" || upRev.Relation.Profile.Signature != "") {
		t.Fatalf("UpsertContactRelation leaked reverse-blocked peer PII: %+v", upRev.Relation.Profile)
	}
	block := true
	upSelf, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "viewer",
		TargetUserID: "friend_ok",
		IsBlocked:    &block,
	})
	if err != nil {
		t.Fatalf("UpsertContactRelation self-block failed: %v", err)
	}
	if upSelf.Relation.Profile != nil && (upSelf.Relation.Profile.Email != "" || upSelf.Relation.Profile.Phone != "" || upSelf.Relation.Profile.Signature != "") {
		t.Fatalf("UpsertContactRelation leaked self-blocked peer PII: %+v", upSelf.Relation.Profile)
	}
	// Restore friend_ok unblocked for subsequent batch tests.
	unblock := false
	_, _ = svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "viewer",
		TargetUserID: "friend_ok",
		IsBlocked:    &unblock,
	})

	// 4. SearchDirectory, SyncContactSnapshot, and ProjectPublicUsersInfo each issue 1 batch block query and 0 per-row IsBlocked calls.
	for _, scope := range []string{"contacts", "all"} {
		db.singleBlockCalls, db.batchBlockCalls = 0, 0
		if _, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "viewer", Scope: scope, Keyword: "Friend"}); err != nil {
			t.Fatalf("SearchDirectory(%s) failed: %v", scope, err)
		}
		if db.singleBlockCalls != 0 || db.batchBlockCalls != 1 {
			t.Fatalf("SearchDirectory(%s) calls: single=%d batch=%d, want single=0 batch=1", scope, db.singleBlockCalls, db.batchBlockCalls)
		}
	}

	db.singleBlockCalls, db.batchBlockCalls = 0, 0
	if _, err := svc.SyncContactSnapshot(ctx, &dto.SyncContactSnapshotReq{UserID: "viewer"}); err != nil {
		t.Fatalf("SyncContactSnapshot failed: %v", err)
	}
	if db.singleBlockCalls != 0 || db.batchBlockCalls != 1 {
		t.Fatalf("SyncContactSnapshot calls: single=%d batch=%d, want single=0 batch=1", db.singleBlockCalls, db.batchBlockCalls)
	}

	db.singleBlockCalls, db.batchBlockCalls = 0, 0
	proj, err := svc.ProjectPublicUsersInfo(ctx, "viewer", []*model.User{users.users["friend_ok"], users.users["friend_blk_me"]})
	if err != nil {
		t.Fatalf("ProjectPublicUsersInfo failed: %v", err)
	}
	if db.singleBlockCalls != 0 || db.batchBlockCalls != 1 {
		t.Fatalf("ProjectPublicUsersInfo calls: single=%d batch=%d, want single=0 batch=1", db.singleBlockCalls, db.batchBlockCalls)
	}
	if proj["friend_blk_me"] == nil || proj["friend_blk_me"].Signature != "" || proj["friend_blk_me"].Account != "" {
		t.Fatalf("ProjectPublicUsersInfo leaked reverse-blocked friend fields: %+v", proj["friend_blk_me"])
	}
}

type recordingSnapshotTxRunner struct {
	snapshotCalls int
}

func (r *recordingSnapshotTxRunner) Transaction(ctx context.Context, fn func(context.Context) error) error {
	return fn(repo.MarkInTransaction(ctx))
}
func (r *recordingSnapshotTxRunner) TransactionStrict(ctx context.Context, fn func(context.Context) error) error {
	return fn(repo.MarkInTransaction(ctx))
}
func (r *recordingSnapshotTxRunner) ReadSnapshot(ctx context.Context, fn func(context.Context) error) error {
	r.snapshotCalls++
	return fn(repo.MarkInTransaction(ctx))
}

type txCheckContactDB struct {
	*stubContactDB
	sawOutsideTx bool
}

func (t *txCheckContactDB) ListDepartments(ctx context.Context) ([]*model.OrgDepartment, int64, error) {
	if !repo.IsInTransaction(ctx) {
		t.sawOutsideTx = true
	}
	return t.stubContactDB.ListDepartments(ctx)
}

func TestContactOrgReadsUseSnapshotTransaction(t *testing.T) {
	ctx := context.Background()
	tx := &recordingSnapshotTxRunner{}
	baseDB := &stubContactDB{
		depts:   []*model.OrgDepartment{{DeptID: "d1", Name: "Eng", AncestorPath: "/", Version: 2}},
		members: []*model.UserDepartmentMember{{DeptID: "d1", UserID: "u1"}},
		version: 2,
	}
	db := &txCheckContactDB{stubContactDB: baseDB}
	users := &stubUserStore{users: map[string]*model.User{
		"u1": {UserID: "u1", Account: "u1", Nickname: "User 1", Status: model.UserStatusActive, PrimaryDeptIDs: []string{"d1"}},
	}}
	svc, err := New(Dependencies{Users: users, Contacts: db, TxRunner: tx})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := svc.GetOrgTree(ctx, &dto.GetOrgTreeReq{OperatorUserID: "u1"}); err != nil {
		t.Fatalf("GetOrgTree failed: %v", err)
	}
	if _, err := svc.GetDeptMembers(ctx, &dto.GetDeptMembersReq{OperatorUserID: "u1", DeptID: "d1"}); err != nil {
		t.Fatalf("GetDeptMembers failed: %v", err)
	}
	if _, err := svc.SearchDirectory(ctx, &dto.SearchDirectoryReq{OperatorUserID: "u1", Scope: "org", Keyword: "User"}); err != nil {
		t.Fatalf("SearchDirectory failed: %v", err)
	}
	if _, err := svc.GetUserProfile(ctx, &dto.GetUserProfileReq{OperatorUserID: "u1", TargetUserID: "u1"}); err != nil {
		t.Fatalf("GetUserProfile failed: %v", err)
	}
	if tx.snapshotCalls != 4 {
		t.Fatalf("expected 4 ReadSnapshot calls across org read methods, got %d", tx.snapshotCalls)
	}
	if db.sawOutsideTx {
		t.Fatal("expected all ListDepartments calls inside ReadSnapshot transaction context")
	}
}

func TestUpsertContactRelationIsIntimateReadWriteAndPreserve(t *testing.T) {
	ctx := context.Background()
	db := &stubContactDB{
		rels: map[[2]string]*model.ContactRelation{
			{"10000", "10001"}: {
				OwnerUserID:  "10000",
				TargetUserID: "10001",
				SourceType:   model.ContactSourcePersonalAdd,
				GroupIDs:     []string{},
			},
		},
	}
	users := &stubUserStore{users: map[string]*model.User{
		"10000": {UserID: "10000", Account: "10000", Nickname: "Alice", Status: model.UserStatusActive},
		"10001": {UserID: "10001", Account: "10001", Nickname: "Bob", Status: model.UserStatusActive},
		"10002": {UserID: "10002", Account: "10002", Nickname: "Stranger", Status: model.UserStatusActive},
	}}
	svc, err := New(Dependencies{Users: users, Contacts: db})
	if err != nil {
		t.Fatal(err)
	}

	// Setting isIntimate on non-contact fails with ContactNotFoundError.
	intimateTrue := true
	if _, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "10000",
		TargetUserID: "10002",
		IsIntimate:   &intimateTrue,
	}); !errs.IsCode(err, errs.ContactNotFoundError) {
		t.Fatalf("expected ContactNotFoundError when setting isIntimate on stranger, got %v", err)
	}

	// Set isIntimate = true on accepted friend.
	upResp, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "10000",
		TargetUserID: "10001",
		IsIntimate:   &intimateTrue,
	})
	if err != nil || !upResp.Relation.IsIntimate {
		t.Fatalf("expected isIntimate=true, got resp=%+v err=%v", upResp, err)
	}

	// Updating remark without passing isIntimate preserves isIntimate=true.
	remark := "Bestie"
	upResp2, err := svc.UpsertContactRelation(ctx, &dto.UpsertContactRelationReq{
		OwnerUserID:  "10000",
		TargetUserID: "10001",
		Remark:       &remark,
	})
	if err != nil || !upResp2.Relation.IsIntimate || upResp2.Relation.Remark != "Bestie" {
		t.Fatalf("expected isIntimate preserved when omitted, got %+v err=%v", upResp2, err)
	}
}

func TestUpdateUserProfileAvatarValidationAndClearing(t *testing.T) {
	ctx := context.Background()
	db := &stubContactDB{}
	users := &stubUserStore{
		users: map[string]*model.User{
			"10000": {UserID: "10000", Account: "10000", Nickname: "Alice", Status: model.UserStatusActive},
		},
	}
	svc := newTestContactService(t, db, users)

	// 1. Valid /media/m_... avatar URL succeeds and persists to avatar_url.
	mediaAvatar := "/media/m_0123456789abcdef"
	resp1, err := svc.UpdateUserProfile(ctx, &dto.UpdateUserProfileReq{
		UserID:    "10000",
		AvatarURL: &mediaAvatar,
	})
	if err != nil || resp1.Profile.AvatarURL != mediaAvatar || users.users["10000"].AvatarURL != mediaAvatar {
		t.Fatalf("UpdateUserProfile media avatar failed: resp=%+v stored=%q err=%v", resp1, users.users["10000"].AvatarURL, err)
	}

	// 2. Valid https:// avatar URL succeeds.
	httpsAvatar := "https://cdn.example.com/u/10000.png"
	resp2, err := svc.UpdateUserProfile(ctx, &dto.UpdateUserProfileReq{
		UserID:    "10000",
		AvatarURL: &httpsAvatar,
	})
	if err != nil || resp2.Profile.AvatarURL != httpsAvatar {
		t.Fatalf("UpdateUserProfile https avatar failed: resp=%+v err=%v", resp2, err)
	}

	// 3. Invalid URLs (javascript:, non-media path, whitespace/control chars) are rejected with ErrArgs.
	for _, bad := range []string{
		"javascript:alert(1)",
		"/media/invalid",
		"/media/m_../evil",
		"https://cdn.example.com/bad url.png",
		"https://cdn.example.com/ctrl\n.png",
	} {
		b := bad
		if _, err := svc.UpdateUserProfile(ctx, &dto.UpdateUserProfileReq{
			UserID:    "10000",
			AvatarURL: &b,
		}); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("expected ErrArgs for invalid avatarURL %q, got %v", bad, err)
		}
	}

	// 4. Empty string clears avatar.
	empty := ""
	respClear, err := svc.UpdateUserProfile(ctx, &dto.UpdateUserProfileReq{
		UserID:    "10000",
		AvatarURL: &empty,
	})
	if err != nil || respClear.Profile.AvatarURL != "" || users.users["10000"].AvatarURL != "" {
		t.Fatalf("expected avatar cleared, got resp=%+v stored=%q err=%v", respClear, users.users["10000"].AvatarURL, err)
	}
}
