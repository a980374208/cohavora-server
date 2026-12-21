// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package user

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/reqctx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/service/auth"
)

// Compile-time proof that auth.Service satisfies PasswordUpdater.
var _ PasswordUpdater = (auth.Service)(nil)

type stubUserStore struct {
	mu       sync.Mutex
	seq      int64
	byID     map[string]*model.User
	byAcct   map[string]*model.User
	getErr   error
	createFn func([]*model.User) error
	findErr  error
}

func newStubUserStore() *stubUserStore {
	return &stubUserStore{
		byID:   make(map[string]*model.User),
		byAcct: make(map[string]*model.User),
	}
}

func (s *stubUserStore) Create(_ context.Context, users []*model.User) error {
	if s.createFn != nil {
		if err := s.createFn(users); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range users {
		if _, dup := s.byAcct[u.Account]; dup {
			return errs.ErrDuplicateKey.WrapMsg("duplicate account")
		}
		if _, dup := s.byID[u.UserID]; dup {
			return errs.ErrDuplicateKey.WrapMsg("duplicate user_id")
		}
		cp := *u
		cp.SearchTokens = append([]string(nil), u.SearchTokens...)
		s.byID[u.UserID] = &cp
		s.byAcct[u.Account] = &cp
	}
	return nil
}

func (s *stubUserStore) FindByUserIDs(_ context.Context, userIDs []string) ([]*model.User, error) {
	if s.findErr != nil {
		return nil, s.findErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*model.User, 0, len(userIDs))
	for _, id := range userIDs {
		if u, ok := s.byID[id]; ok {
			cp := *u
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *stubUserStore) FindWithError(ctx context.Context, userIDs []string) ([]*model.User, error) {
	return s.FindByUserIDs(ctx, userIDs)
}

func (s *stubUserStore) GetByAccount(_ context.Context, account string) (*model.User, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.byAcct[account]
	if !ok {
		return nil, errs.ErrRecordNotFound.WrapMsg("user not found")
	}
	cp := *u
	return &cp, nil
}

func (s *stubUserStore) FindByAccounts(_ context.Context, accounts []string) ([]*model.User, error) {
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

func (s *stubUserStore) TakeByExactIdentifier(ctx context.Context, identifier string) (*model.User, error) {
	return s.GetByAccount(ctx, identifier)
}

func (s *stubUserStore) SearchByPrefix(_ context.Context, _, _ string, _ []string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (s *stubUserStore) ListAll(_ context.Context, _ string, _, _ int64) ([]*model.User, int64, error) {
	return nil, 0, nil
}

func (s *stubUserStore) UpdateProfile(_ context.Context, _, _ string, _ map[string]any) error {
	return nil
}

func (s *stubUserStore) UpdatePassword(_ context.Context, _, _, _ string) (int64, error) {
	return 0, nil
}

func (s *stubUserStore) IncrementAuthEpoch(_ context.Context, _, _ string) (int64, error) {
	return 0, nil
}

func (s *stubUserStore) UpdateStatusAndBumpEpoch(_ context.Context, _, _ string, _ int32) (int64, error) {
	return 0, nil
}

func (s *stubUserStore) NextUserID(_ context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	return fmt.Sprintf("%08d", s.seq), nil
}

type stubPasswordUpdater struct {
	gotReq *dto.ChangePasswordReq
	resp   *dto.ChangePasswordResp
	err    error
}

func (s *stubPasswordUpdater) ChangePassword(_ context.Context, req *dto.ChangePasswordReq) (*dto.ChangePasswordResp, error) {
	s.gotReq = req
	return s.resp, s.err
}

func TestGetUsersPublicInfoScrubsSecretsAndHandlesEmpty(t *testing.T) {
	store := newStubUserStore()
	_ = store.Create(context.Background(), []*model.User{
		{
			UserID:       "00000001",
			Account:      "alice",
			Nickname:     "Alice",
			Password:     "$2a$10$supersecrethash",
			SaltValue:    "legacy-salt",
			SearchTokens: []string{"alice", "secret-token"},
			AvatarURL:    "https://cdn.example.com/alice.png",
			Email:        "alice@example.com",
			Phone:        "13800138000",
			EmployeeNo:   "E00001",
			JobTitle:     "Architect",
			Signature:    "RTC",
			Status:       model.UserStatusActive,
		},
	})
	svc := NewService(Options{Users: store})

	// Empty / whitespace-only IDs return empty slice without hitting store error.
	store.findErr = errors.New("should not be called")
	emptyResp, err := svc.GetUsersPublicInfo(context.Background(), &dto.GetUsersInfoReq{UserIDs: []string{" ", ""}})
	if err != nil {
		t.Fatalf("empty GetUsersPublicInfo failed: %v", err)
	}
	if emptyResp == nil || emptyResp.UsersInfo == nil || len(emptyResp.UsersInfo) != 0 {
		t.Fatalf("expected non-nil empty slice, got %+v", emptyResp)
	}
	store.findErr = nil

	resp, err := svc.GetUsersPublicInfo(context.Background(), &dto.GetUsersInfoReq{UserIDs: []string{"00000001", "00000001", "missing"}})
	if err != nil {
		t.Fatalf("GetUsersPublicInfo failed: %v", err)
	}
	if len(resp.UsersInfo) != 1 {
		t.Fatalf("len(UsersInfo) = %d, want 1", len(resp.UsersInfo))
	}
	info := resp.UsersInfo[0]
	if info.UserID != "00000001" || info.Nickname != "Alice" ||
		info.FaceURL != "https://cdn.example.com/alice.png" || info.AvatarURL != "https://cdn.example.com/alice.png" ||
		info.Account != "" || info.Email != "" || info.Phone != "" ||
		info.EmployeeNo != "" || info.JobTitle != "" || info.Signature != "" || info.Status != 0 {
		t.Fatalf("expected minimized stranger public info, got %+v", info)
	}

	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	text := string(raw)
	for _, forbidden := range []string{"supersecrethash", "legacy-salt", "secret-token", "password", "saltValue", "searchTokens", "alice@example.com", "13800138000", "E00001", "Architect", `"account"`, `"status"`} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("serialized stranger response leaked %q: %s", forbidden, text)
		}
	}

	// Self lookup via RequestContext retains non-PII profile fields while still omitting Email/Phone.
	selfCtx := reqctx.WithContext(context.Background(), reqctx.RequestContext{UserID: "00000001"})
	selfResp, err := svc.GetUsersPublicInfo(selfCtx, &dto.GetUsersInfoReq{UserIDs: []string{"00000001"}})
	if err != nil || len(selfResp.UsersInfo) != 1 {
		t.Fatalf("self GetUsersPublicInfo failed: %+v err=%v", selfResp, err)
	}
	selfInfo := selfResp.UsersInfo[0]
	if selfInfo.Account != "alice" || selfInfo.EmployeeNo != "E00001" || selfInfo.JobTitle != "Architect" || selfInfo.Signature != "RTC" || selfInfo.Email != "" || selfInfo.Phone != "" {
		t.Fatalf("unexpected self public info: %+v", selfInfo)
	}

	// Batch size limits reject oversized requests (>100 unique IDs or >200 raw IDs).
	tooManyUnique := make([]string, 101)
	for i := range tooManyUnique {
		tooManyUnique[i] = fmt.Sprintf("u_%03d", i)
	}
	if _, err := svc.GetUsersPublicInfo(selfCtx, &dto.GetUsersInfoReq{UserIDs: tooManyUnique}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for >100 unique IDs, got %v", err)
	}
	tooManyRaw := make([]string, 201)
	for i := range tooManyRaw {
		tooManyRaw[i] = "00000001"
	}
	if _, err := svc.GetUsersPublicInfo(selfCtx, &dto.GetUsersInfoReq{UserIDs: tooManyRaw}); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError for >200 raw IDs, got %v", err)
	}
}

func TestRegisterUserSuccessAndMetrics(t *testing.T) {
	store := newStubUserStore()
	reg := metrics.NewRegistry()
	svc := NewService(Options{
		Users:   store,
		Metrics: reg,
	})

	err := svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "  alice  ",
		Nickname: "  Alice Chen ",
		Password: "Password#2026",
		Email:    " alice@example.com ",
		Phone:    " 13800138000 ",
	})
	if err != nil {
		t.Fatalf("RegisterUser failed: %v", err)
	}

	created, err := store.GetByAccount(context.Background(), "alice")
	if err != nil {
		t.Fatalf("GetByAccount failed: %v", err)
	}
	if len(created.UserID) != 8 || created.UserID != "00000001" {
		t.Fatalf("UserID = %q, want 8-digit 00000001", created.UserID)
	}
	if created.Nickname != "Alice Chen" || created.Email != "alice@example.com" || created.Phone != "13800138000" {
		t.Fatalf("unexpected stored fields: %+v", created)
	}
	if created.Status != model.UserStatusActive || created.AuthEpoch != 1 {
		t.Fatalf("Status=%d AuthEpoch=%d, want 0 and 1", created.Status, created.AuthEpoch)
	}
	if created.SaltValue != "" || !password.Verify(created.Password, "Password#2026") {
		t.Fatalf("invalid bcrypt hash or non-empty salt: salt=%q hash=%q", created.SaltValue, created.Password)
	}
	if len(created.SearchTokens) == 0 {
		t.Fatal("expected SearchTokens to be populated")
	}
	for _, tok := range created.SearchTokens {
		if tok == created.UserID {
			t.Fatalf("SearchTokens must never index UserID: %+v", created.SearchTokens)
		}
	}

	rr := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rr.Body.String(), "user_register_total 1") {
		t.Fatalf("expected user_register_total 1 in metrics output, got:\n%s", rr.Body.String())
	}
}

func TestRegisterUserValidationAndDuplicates(t *testing.T) {
	store := newStubUserStore()
	svc := NewService(Options{Users: store})

	badInputs := []struct {
		name string
		req  *dto.RegisterUserReq
		code int
	}{
		{name: "nil_req", req: nil, code: errs.ArgsError},
		{name: "blank_account", req: &dto.RegisterUserReq{Account: "  ", Nickname: "N", Password: "Password1"}, code: errs.ArgsError},
		{name: "blank_nickname", req: &dto.RegisterUserReq{Account: "a", Nickname: "  ", Password: "Password1"}, code: errs.ArgsError},
		{name: "short_password", req: &dto.RegisterUserReq{Account: "a", Nickname: "N", Password: "12345"}, code: errs.ArgsError},
		{name: "long_password", req: &dto.RegisterUserReq{Account: "a", Nickname: "N", Password: strings.Repeat("x", 73)}, code: errs.ArgsError},
		{name: "utf8_over_72_bytes", req: &dto.RegisterUserReq{Account: "a", Nickname: "N", Password: strings.Repeat("密", 25)}, code: errs.ArgsError},
	}
	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if err := svc.RegisterUser(context.Background(), tc.req); !errs.IsCode(err, tc.code) {
				t.Fatalf("RegisterUser err=%v, want code %d", err, tc.code)
			}
		})
	}

	// Duplicate account via GetByAccount.
	if err := svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "alice",
		Nickname: "Alice",
		Password: "Password1",
	}); err != nil {
		t.Fatalf("initial RegisterUser failed: %v", err)
	}
	if err := svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "alice",
		Nickname: "Alice2",
		Password: "Password2",
	}); !errs.IsCode(err, errs.HasRegistered) {
		t.Fatalf("duplicate RegisterUser err=%v, want HasRegistered (%d)", err, errs.HasRegistered)
	}

	// Race condition: duplicate account key returned by Create maps to ErrRegisteredAlready.
	store.createFn = func(_ []*model.User) error {
		return errs.ErrDuplicateKey.WrapMsg("duplicate account race")
	}
	if err := svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "bob",
		Nickname: "Bob",
		Password: "Password1",
	}); !errs.IsCode(err, errs.HasRegistered) {
		t.Fatalf("race duplicate Create err=%v, want HasRegistered (%d)", err, errs.HasRegistered)
	}
	store.createFn = nil

	// user_id collision (e.g. after sequence fallback) allocates next user_id and succeeds instead of returning HasRegistered.
	store.mu.Lock()
	nextCollidingID := fmt.Sprintf("%08d", store.seq+1)
	store.byID[nextCollidingID] = &model.User{UserID: nextCollidingID, Account: "seeded_legacy"}
	store.mu.Unlock()
	if err := svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "charlie",
		Nickname: "Charlie",
		Password: "Password1",
	}); err != nil {
		t.Fatalf("RegisterUser after single user_id collision failed: %v", err)
	}
	charlie, err := store.GetByAccount(context.Background(), "charlie")
	if err != nil || charlie.UserID == nextCollidingID {
		t.Fatalf("expected charlie to receive reallocated user_id (!= %s), got (%+v, %v)", nextCollidingID, charlie, err)
	}

	// Persistent user_id collision returns DuplicateKeyError rather than falsely reporting HasRegistered.
	store.createFn = func(_ []*model.User) error {
		return errs.ErrDuplicateKey.WrapMsg("E11000 duplicate key error index: user_id_1")
	}
	err = svc.RegisterUser(context.Background(), &dto.RegisterUserReq{
		Account:  "dave",
		Nickname: "Dave",
		Password: "Password1",
	})
	if errs.IsCode(err, errs.HasRegistered) || !errs.IsCode(err, errs.DuplicateKeyError) {
		t.Fatalf("persistent user_id collision err=%v, want DuplicateKeyError (not HasRegistered)", err)
	}
}

func TestUpdateUserPasswordDelegation(t *testing.T) {
	updater := &stubPasswordUpdater{
		resp: &dto.ChangePasswordResp{},
	}
	svc := NewService(Options{
		Users:           newStubUserStore(),
		PasswordUpdater: updater,
	})
	req := &dto.ChangePasswordReq{
		UserID:          "00000001",
		Password:        "NewPass123",
		CurrentPassword: "OldPass123",
	}
	resp, err := svc.UpdateUserPassword(context.Background(), req)
	if err != nil {
		t.Fatalf("UpdateUserPassword failed: %v", err)
	}
	if resp == nil || updater.gotReq != req {
		t.Fatalf("expected request %v to be delegated, got %v", req, updater.gotReq)
	}

	// Nil updater returns server error.
	noUpdaterSvc := NewService(Options{Users: newStubUserStore()})
	if _, err := noUpdaterSvc.UpdateUserPassword(context.Background(), req); !errs.IsCode(err, errs.ServerInternalError) {
		t.Fatalf("expected ServerInternalError when PasswordUpdater nil, got %v", err)
	}
}
