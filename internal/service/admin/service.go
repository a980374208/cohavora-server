// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package admin implements founder console authentication, account lifecycle controls,
// and bounded-concurrency bulk user/organization imports.
package admin

import (
	"context"
	"crypto/subtle"
	"errors"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/jwt"
	"github.com/a980374208/cohavora-server/internal/pkg/metrics"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	defaultAdminTokenTTL         = 24 * time.Hour
	defaultMaxConcurrentImports  = 2
	founderStatusLockRedisKey    = "cohavora:admin:founder_status_lock"
	founderStatusLockTTL         = 5 * time.Second
	founderStatusLockRetryCount  = 20
	founderStatusLockRetryDelay  = 25 * time.Millisecond
)

var releaseFounderLockScript = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

// AuthAdminOps defines the session and account-status operations delegated to auth.Service.
type AuthAdminOps interface {
	RevokeAllUserSessions(ctx context.Context, req *dto.RevokeAllUserSessionsReq) (*dto.RevokeAllUserSessionsResp, error)
	SetUserAccountStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error)
}

// OrgWriteCoordinator serializes org mutations with the shared org write lock and drains any interrupted WAL plan first.
type OrgWriteCoordinator interface {
	WithOrgWriteLockAndResume(ctx context.Context, fn func(context.Context) error) error
}

// Options configures an admin Service instance.
type Options struct {
	Users         repo.UserStore
	Contacts      repo.ContactDB
	OrgWrite      OrgWriteCoordinator
	TxRunner      repo.TxRunner
	Auth          AuthAdminOps
	Redis         goredis.UniversalClient
	AdminJWT      *jwt.Manager
	AdminTokenTTL time.Duration
	OrgFounders   []string
	EventHub      *events.Hub
	Metrics       *metrics.Registry
	Logger               *zap.Logger
	BcryptWorkers        int
	MaxConcurrentImports int
	// HashFunc overrides password.Hash strictly for testing bounded bcrypt concurrency.
	HashFunc func(string) (string, error)
}

// Service implements founder authentication, user lifecycle administration, and bulk imports.
type Service struct {
	users           repo.UserStore
	contacts        repo.ContactDB
	orgWrite        OrgWriteCoordinator
	txRunner        repo.TxRunner
	auth            AuthAdminOps
	rdb             goredis.UniversalClient
	adminJWT        *jwt.Manager
	adminTokenTTL   time.Duration
	founders        []string
	founderSet      map[string]struct{}
	eventHub        *events.Hub
	metrics         *metrics.Registry
	log             *zap.Logger
	bcryptWorkers   int
	hashFunc        func(string) (string, error)
	importSem       chan struct{}
	founderStatusMu sync.Mutex
}

// NewService constructs an admin Service from opts.
func NewService(opts Options) *Service {
	ttl := opts.AdminTokenTTL
	if ttl <= 0 {
		ttl = defaultAdminTokenTTL
	}
	founders, founderSet := normalizeFounders(opts.OrgFounders)
	workers := opts.BcryptWorkers
	if workers <= 0 {
		workers = max(1, runtime.GOMAXPROCS(0)/4)
	}
	hashFn := opts.HashFunc
	if hashFn == nil {
		hashFn = password.Hash
	}
	log := opts.Logger
	if log == nil {
		log = zap.NewNop()
	}
	maxImports := opts.MaxConcurrentImports
	if maxImports <= 0 {
		maxImports = defaultMaxConcurrentImports
	}
	return &Service{
		users:         opts.Users,
		contacts:      opts.Contacts,
		orgWrite:      opts.OrgWrite,
		txRunner:      opts.TxRunner,
		auth:          opts.Auth,
		rdb:           opts.Redis,
		adminJWT:      opts.AdminJWT,
		adminTokenTTL: ttl,
		founders:      founders,
		founderSet:    founderSet,
		eventHub:      opts.EventHub,
		metrics:       opts.Metrics,
		log:           log,
		bcryptWorkers: workers,
		hashFunc:      hashFn,
		importSem:     make(chan struct{}, maxImports),
	}
}

func normalizeFounders(raw []string) ([]string, map[string]struct{}) {
	set := make(map[string]struct{}, len(raw))
	list := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		if _, dup := set[trimmed]; dup {
			continue
		}
		set[trimmed] = struct{}{}
		list = append(list, trimmed)
	}
	return list, set
}

func (s *Service) isFounder(u *model.User) bool {
	if s == nil || u == nil || len(s.founderSet) == 0 {
		return false
	}
	if _, ok := s.founderSet[strings.TrimSpace(u.Account)]; ok {
		return true
	}
	_, ok := s.founderSet[strings.TrimSpace(u.UserID)]
	return ok
}

// AdminLogin authenticates an allowlisted founder and stores an isolated admin JWT in Redis.
func (s *Service) AdminLogin(ctx context.Context, req *dto.AdminLoginReq) (*dto.AdminLoginResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil || strings.TrimSpace(req.Account) == "" || req.Password == "" {
		return nil, errs.ErrArgs.WrapMsg("account and password are required")
	}
	if s == nil || s.users == nil || s.adminJWT == nil || s.rdb == nil {
		return nil, errs.ErrInternalServer.WrapMsg("admin service dependencies unavailable")
	}

	account := strings.TrimSpace(req.Account)
	u, err := s.users.GetByAccount(ctx, account)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) || errs.IsCode(err, errs.NotFoundAccountErr) {
			return nil, errs.ErrUserPasswordError.WrapMsg("wrong password or user account")
		}
		return nil, err
	}
	if u == nil || !password.Verify(u.Password, req.Password) {
		return nil, errs.ErrUserPasswordError.WrapMsg("wrong password or user account")
	}
	if u.Status == model.UserStatusDisabled {
		return nil, errs.ErrAccountDisabled.WrapMsg("account is disabled")
	}
	if !s.isFounder(u) {
		return nil, errs.ErrNoPermission.WrapMsg("founder permission required")
	}

	token, _, _, err := s.adminJWT.CreateAccessToken(jwt.AccessClaims{
		UserID:    u.UserID,
		AuthEpoch: u.AuthEpoch,
		TokenType: "admin",
	}, s.adminTokenTTL)
	if err != nil {
		return nil, err
	}
	if err := s.rdb.Set(ctx, redisrepo.AdminTokenKey(u.UserID), token, s.adminTokenTTL).Err(); err != nil {
		return nil, errs.WrapMsg(err, "store admin token failed")
	}

	return &dto.AdminLoginResp{
		AdminAccount: u.Account,
		AdminToken:   token,
		Nickname:     u.Nickname,
	}, nil
}

// VerifyFounderToken validates an admin JWT against Redis and the live founder allowlist.
// Token/session rejections return 1501..1507 (HTTP 401); founder/epoch/status rejections return 1002 (HTTP 403).
func (s *Service) VerifyFounderToken(ctx context.Context, rawToken string) (*model.User, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" {
		return nil, errs.ErrTokenInvalid.WrapMsg("missing admin token")
	}
	if s == nil || s.adminJWT == nil || s.rdb == nil || s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("admin service dependencies unavailable")
	}

	claims, err := s.adminJWT.ParseAccessToken(rawToken)
	if err != nil {
		return nil, err
	}
	if claims.TokenType != "admin" {
		return nil, errs.ErrTokenInvalid.WrapMsg("invalid admin token type")
	}

	stored, err := s.rdb.Get(ctx, redisrepo.AdminTokenKey(claims.UserID)).Result()
	if errors.Is(err, goredis.Nil) {
		return nil, errs.ErrTokenInvalid.WrapMsg("admin token not found")
	}
	if err != nil {
		return nil, errs.WrapMsg(err, "lookup admin token failed")
	}
	if subtle.ConstantTimeCompare([]byte(stored), []byte(rawToken)) != 1 {
		return nil, errs.ErrTokenInvalid.WrapMsg("admin token mismatch")
	}

	if len(s.founders) == 0 {
		return nil, errs.ErrNoPermission.WrapMsg("no org founders configured")
	}
	users, err := s.users.FindByUserIDs(ctx, []string{claims.UserID})
	if err != nil {
		return nil, err
	}
	if len(users) == 0 || users[0] == nil {
		return nil, errs.ErrNoPermission.WrapMsg("founder user not found")
	}
	u := users[0]
	if u.Status == model.UserStatusDisabled {
		return nil, errs.ErrNoPermission.WrapMsg("account is disabled")
	}
	if claims.AuthEpoch != u.AuthEpoch {
		return nil, errs.ErrNoPermission.WrapMsg("admin credentials expired")
	}
	if !s.isFounder(u) {
		return nil, errs.ErrNoPermission.WrapMsg("founder permission required")
	}
	return u, nil
}

// AdminLogout deletes the caller's isolated admin token from Redis.
func (s *Service) AdminLogout(ctx context.Context, userID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	uid := strings.TrimSpace(userID)
	if uid == "" {
		return errs.ErrArgs.WrapMsg("userID is required")
	}
	if s == nil || s.rdb == nil {
		return errs.ErrInternalServer.WrapMsg("redis client unavailable")
	}
	if err := s.rdb.Del(ctx, redisrepo.AdminTokenKey(uid)).Err(); err != nil {
		return errs.WrapMsg(err, "delete admin token failed")
	}
	return nil
}

// GetMe projects the authenticated founder profile and configured founder allowlist count.
func (s *Service) GetMe(_ context.Context, founder *model.User) *dto.AdminMeResp {
	count := 0
	if s != nil {
		count = len(s.founders)
	}
	if founder == nil {
		return &dto.AdminMeResp{FoundersCount: count}
	}
	return &dto.AdminMeResp{
		UserID:        founder.UserID,
		Account:       founder.Account,
		Nickname:      founder.Nickname,
		FoundersCount: count,
	}
}

func (s *Service) acquireFounderStatusLock(ctx context.Context) (func(), error) {
	s.founderStatusMu.Lock()
	if s.rdb == nil {
		return func() { s.founderStatusMu.Unlock() }, nil
	}
	token := uuid.NewString()
	acquired := false
	for attempt := 0; attempt < founderStatusLockRetryCount; attempt++ {
		ok, err := s.rdb.SetNX(ctx, founderStatusLockRedisKey, token, founderStatusLockTTL).Result()
		if err != nil {
			s.founderStatusMu.Unlock()
			return nil, errs.WrapMsg(err, "acquire founder status lock failed")
		}
		if ok {
			acquired = true
			break
		}
		select {
		case <-ctx.Done():
			s.founderStatusMu.Unlock()
			return nil, ctx.Err()
		case <-time.After(founderStatusLockRetryDelay):
		}
	}
	if !acquired {
		s.founderStatusMu.Unlock()
		return nil, errs.ErrNoPermission.WrapMsg("another founder status change is in progress, please retry")
	}
	return func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = releaseFounderLockScript.Run(releaseCtx, s.rdb, []string{founderStatusLockRedisKey}, token).Err()
		s.founderStatusMu.Unlock()
	}, nil
}

func (s *Service) countOtherActiveFounders(ctx context.Context, excludeUserID string) (int, error) {
	if s == nil || s.users == nil || len(s.founders) == 0 {
		return 0, nil
	}
	seen := make(map[string]*model.User, len(s.founders))
	byID, err := s.users.FindByUserIDs(ctx, s.founders)
	if err != nil {
		return 0, err
	}
	for _, u := range byID {
		if u != nil && u.UserID != "" {
			seen[u.UserID] = u
		}
	}
	byAcct, err := s.users.FindByAccounts(ctx, s.founders)
	if err != nil {
		return 0, err
	}
	for _, u := range byAcct {
		if u != nil && u.UserID != "" {
			seen[u.UserID] = u
		}
	}
	activeOthers := 0
	for uid, u := range seen {
		if uid == excludeUserID {
			continue
		}
		if u.Status == model.UserStatusActive && s.isFounder(u) {
			activeOthers++
		}
	}
	return activeOthers, nil
}

// SetUserStatus enables (0) or disables (1) a user account and clears any admin token on disable.
// Disabling oneself or the last active founder is rejected to prevent administrative lockout.
func (s *Service) SetUserStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil || strings.TrimSpace(req.UserID) == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	if req.Status != model.UserStatusActive && req.Status != model.UserStatusDisabled {
		return nil, errs.ErrArgs.WrapMsg("valid status (0 or 1) is required")
	}
	if s == nil || s.auth == nil {
		return nil, errs.ErrInternalServer.WrapMsg("auth service unavailable")
	}

	uid := strings.TrimSpace(req.UserID)
	operatorID := strings.TrimSpace(req.OperatorUserID)
	if req.Status == model.UserStatusDisabled && operatorID != "" && uid == operatorID {
		return nil, errs.ErrNoPermission.WrapMsg("cannot disable your own founder account")
	}

	if req.Status == model.UserStatusDisabled && s.users != nil && len(s.founders) > 0 {
		unlock, lockErr := s.acquireFounderStatusLock(ctx)
		if lockErr != nil {
			return nil, lockErr
		}
		defer unlock()

		targets, findErr := s.users.FindByUserIDs(ctx, []string{uid})
		if findErr != nil {
			return nil, findErr
		}
		if len(targets) > 0 && targets[0] != nil && s.isFounder(targets[0]) {
			remaining, countErr := s.countOtherActiveFounders(ctx, targets[0].UserID)
			if countErr != nil {
				return nil, countErr
			}
			if remaining == 0 {
				return nil, errs.ErrNoPermission.WrapMsg("cannot disable the last active organization founder")
			}
		}
	}

	resp, err := s.auth.SetUserAccountStatus(ctx, &dto.SetUserAccountStatusReq{
		UserID: uid,
		Status: req.Status,
		Reason: strings.TrimSpace(req.Reason),
	})
	if err != nil {
		return nil, err
	}
	if req.Status == model.UserStatusDisabled && s.rdb != nil {
		if delErr := s.rdb.Del(ctx, redisrepo.AdminTokenKey(uid)).Err(); delErr != nil {
			s.log.Warn("delete admin token on user disable failed", zap.String("userID", uid), zap.Error(delErr))
		}
	}
	return resp, nil
}

// ForceLogoutUser clears any admin token and revokes all active client sessions for the target user.
func (s *Service) ForceLogoutUser(ctx context.Context, req *dto.ForceLogoutUserReq) (*dto.RevokeAllUserSessionsResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req == nil || strings.TrimSpace(req.UserID) == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	if s == nil || s.auth == nil {
		return nil, errs.ErrInternalServer.WrapMsg("auth service unavailable")
	}

	uid := strings.TrimSpace(req.UserID)
	if operatorID := strings.TrimSpace(req.OperatorUserID); operatorID != "" && uid == operatorID {
		return nil, errs.ErrNoPermission.WrapMsg("cannot force logout your own founder account")
	}
	if s.rdb != nil {
		if err := s.rdb.Del(ctx, redisrepo.AdminTokenKey(uid)).Err(); err != nil {
			return nil, errs.WrapMsg(err, "delete admin token failed")
		}
	}
	bumpEpoch := true
	if req.BumpEpoch != nil {
		bumpEpoch = *req.BumpEpoch
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = model.RevokeReasonAdminKick
	}
	return s.auth.RevokeAllUserSessions(ctx, &dto.RevokeAllUserSessionsReq{
		UserID:    uid,
		Reason:    reason,
		BumpEpoch: bumpEpoch,
	})
}
