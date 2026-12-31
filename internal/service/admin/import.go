// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package admin

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/password"
	"github.com/a980374208/cohavora-server/internal/pkg/safe"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/pkg/xlsx"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	redisrepo "github.com/a980374208/cohavora-server/internal/repo/redis"
)

type passwordChangeEffect struct {
	userID  string
	account string
	epoch   int64
}

type importTxEffects struct {
	invalidateIDs   []string
	invalidateAccts []string
	passwordChanged []passwordChangeEffect
	registeredCount int
}

const (
	maxJobTitleRunes          = 64
	maxSignatureRunes         = 128
	orgWriteLockTTL           = 30 * time.Second
	orgWriteLockWaitTimeout   = 15 * time.Second
	orgWriteLockRetryInterval = 25 * time.Millisecond
)

type preparedImportItem struct {
	row            xlsx.ImportUserRow
	account        string
	deptPath       string
	isLeader       bool
	existing       *model.User
	hashedPassword string
}

// ImportUsers validates, hashes passwords in a bounded bcrypt worker pool, upserts users and
// slash-delimited departments, rebuilds search_tokens, bumps org tree version, and notifies clients.
func (s *Service) ImportUsers(ctx context.Context, rows []xlsx.ImportUserRow) (*dto.ImportUsersResp, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(rows) == 0 {
		return nil, errs.ErrArgs.WrapMsg("import rows are empty")
	}
	if s == nil || s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	if s.contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("contact store unavailable")
	}
	if s.importSem != nil {
		select {
		case s.importSem <- struct{}{}:
			defer func() { <-s.importSem }()
		case <-ctx.Done():
			return nil, errs.ErrArgs.WrapMsg("import request canceled or timed out while waiting for import slot")
		}
	}

	items, hashIndices, err := s.prepareImportItems(ctx, rows)
	if err != nil {
		return nil, err
	}
	if err := s.hashImportPasswords(ctx, items, hashIndices); err != nil {
		return nil, err
	}

	var (
		newVer           int64
		dirtyOrg         bool
		createdUserIDs   []string
		updatedUserIDs   []string
		createdDeptPaths []string
		effects          *importTxEffects
	)
	strictTx, _ := s.txRunner.(repo.StrictTxRunner)
	markDirty := func() { dirtyOrg = true }
	runWithOrgLock := func(fn func(context.Context) error) error {
		if s.orgWrite != nil {
			return s.orgWrite.WithOrgWriteLockAndResume(ctx, fn)
		}
		return s.withOrgWriteLock(ctx, fn)
	}
	runImportBatch := func(opCtx context.Context, txEffects *importTxEffects) (fnErr error) {
		if txEffects == nil {
			defer func() {
				if !dirtyOrg {
					return
				}
				bumpCtx, cancel := context.WithTimeout(context.WithoutCancel(opCtx), 5*time.Second)
				defer cancel()
				bumpedVer, bumpErr := s.contacts.BumpOrgTreeVersion(bumpCtx, time.Now().UnixMilli())
				if bumpErr != nil {
					s.log.Warn("bump org tree version failed after org mutation", zap.Error(bumpErr))
					if fnErr == nil {
						fnErr = bumpErr
					}
					return
				}
				newVer = bumpedVer
			}()
		}

		depts, _, loadErr := s.contacts.ListDepartments(opCtx)
		if loadErr != nil {
			return loadErr
		}
		catalog := repo.NewDepartmentCatalog(depts)
		// Reject ambiguous paths before writing even the first row on standalone stores.
		for i := range items {
			if items[i].deptPath != "" {
				if _, _, err := catalog.Resolve(items[i].deptPath); err != nil {
					return err
				}
			}
		}
		var orgCode string

		ensureOrgCode := func() (string, error) {
			if orgCode != "" {
				return orgCode, nil
			}
			code, codeErr := s.contacts.EnsureOrgCode(opCtx)
			if codeErr != nil {
				return "", codeErr
			}
			orgCode = code
			return orgCode, nil
		}

		for i := range items {
			if err := opCtx.Err(); err != nil {
				return err
			}
			item := &items[i]
			// Re-read the user snapshot under the org write lock so concurrent writes are not overwritten.
			fresh, getErr := s.users.GetByAccount(opCtx, item.account)
			if getErr != nil {
				if !errs.IsCode(getErr, errs.RecordNotFoundError) && !errs.IsCode(getErr, errs.NotFoundAccountErr) {
					return getErr
				}
				fresh = nil
			}
			item.existing = fresh
			if item.existing == nil && item.hashedPassword == "" {
				return errs.ErrArgs.WrapMsg(fmt.Sprintf("row %d (%s): password is required for new user", i+1, item.account))
			}

			var (
				deptIDs   []string
				deptNames []string
			)
			if item.deptPath != "" {
				leaf, created, deptErr := s.resolveImportDepartment(opCtx, item.deptPath, catalog, markDirty)
				if deptErr != nil {
					return deptErr
				}
				if created {
					createdDeptPaths = append(createdDeptPaths, item.deptPath)
				}
				deptIDs = []string{leaf.DeptID}
				deptNames = []string{leaf.Name}
			}

			if item.existing == nil {
				uid, createErr := s.createImportedUser(opCtx, item, deptIDs, deptNames, ensureOrgCode, markDirty, txEffects)
				if createErr != nil {
					return createErr
				}
				createdUserIDs = append(createdUserIDs, uid)
			} else {
				uid, updateErr := s.updateImportedUser(opCtx, item, deptIDs, deptNames, catalog, ensureOrgCode, markDirty, txEffects)
				if updateErr != nil {
					return updateErr
				}
				updatedUserIDs = append(updatedUserIDs, uid)
			}
		}

		if txEffects != nil && dirtyOrg {
			if fenceDB, ok := s.contacts.(repo.OrgFenceDB); ok {
				fencedVer, fErr := fenceDB.ClaimOrgWriteFence(opCtx, 0, false, time.Now().UnixMilli())
				if fErr != nil {
					return fErr
				}
				newVer = fencedVer
			} else {
				bumpedVer, bErr := s.contacts.BumpOrgTreeVersion(opCtx, time.Now().UnixMilli())
				if bErr != nil {
					return bErr
				}
				newVer = bumpedVer
			}
		}
		return nil
	}

	lockErr := runWithOrgLock(func(lockCtx context.Context) error {
		if strictTx != nil {
			return strictTx.TransactionStrict(lockCtx, func(txCtx context.Context) error {
				dirtyOrg = false
				newVer = 0
				createdUserIDs = nil
				updatedUserIDs = nil
				createdDeptPaths = nil
				effects = &importTxEffects{}
				return runImportBatch(txCtx, effects)
			})
		}
		return runImportBatch(lockCtx, nil)
	})

	if lockErr == nil && effects != nil {
		postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if inv, ok := s.users.(repo.UserCacheInvalidator); ok && len(effects.invalidateIDs) > 0 {
			inv.InvalidateUsers(postCtx, effects.invalidateIDs, effects.invalidateAccts)
		}
		for _, pw := range effects.passwordChanged {
			if inv, ok := s.users.(repo.UserCacheInvalidator); ok {
				inv.SyncUserEpochAfterTx(postCtx, pw.userID, pw.account, pw.epoch)
			}
			if s.rdb != nil {
				if delErr := s.rdb.Del(postCtx, redisrepo.AdminTokenKey(pw.userID)).Err(); delErr != nil {
					s.log.Warn("delete admin token on imported user password update failed",
						zap.String("userID", pw.userID),
						zap.Error(delErr),
					)
				}
			}
			if s.auth != nil {
				if _, rErr := s.auth.RevokeAllUserSessions(postCtx, &dto.RevokeAllUserSessionsReq{
					UserID:    pw.userID,
					Reason:    model.RevokeReasonPasswordChanged,
					BumpEpoch: false,
				}); rErr != nil {
					s.log.Warn("revoke sessions on imported user password update failed",
						zap.String("userID", pw.userID),
						zap.Error(rErr),
					)
				}
			}
		}
		cancel()
		for i := 0; i < effects.registeredCount; i++ {
			s.metrics.IncUserRegistered()
		}
	}

	var notifiedTo int64
	if newVer > 0 && s.eventHub != nil {
		pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if pubErr := s.eventHub.PublishOrgTreeUpdated(pubCtx, newVer); pubErr != nil {
			s.log.Warn("publish org tree updated failed after import", zap.Int64("treeVersion", newVer), zap.Error(pubErr))
		} else {
			notifiedTo = newVer
		}
		cancel()
	}
	if lockErr != nil {
		return nil, lockErr
	}

	return &dto.ImportUsersResp{
		ImportedCount:     len(createdUserIDs) + len(updatedUserIDs),
		CreatedCount:      len(createdUserIDs),
		UpdatedCount:      len(updatedUserIDs),
		TreeVersion:       newVer,
		CreatedUserIDs:    createdUserIDs,
		UpdatedUserIDs:    updatedUserIDs,
		CreatedDeptPaths:  createdDeptPaths,
		OrgTreeNotifiedTo: notifiedTo,
	}, nil
}

func (s *Service) withOrgWriteLock(ctx context.Context, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	workCtx := ctx
	if s.rdb != nil {
		lockCtx, cancel := context.WithTimeout(ctx, orgWriteLockWaitTimeout)
		leaseCtx, release, err := redisrepo.AcquireDistributedLockContext(
			lockCtx,
			s.rdb,
			redisrepo.OrgWriteLockKey(),
			orgWriteLockTTL,
			orgWriteLockRetryInterval,
		)
		cancel()
		if err != nil {
			return errs.WrapMsg(err, "acquire organization write lock failed")
		}
		defer release()
		derived, cancelWork := context.WithCancelCause(ctx)
		stopWatch := context.AfterFunc(leaseCtx, func() {
			cancelWork(context.Cause(leaseCtx))
		})
		defer func() {
			stopWatch()
			cancelWork(nil)
		}()
		workCtx = derived
	}
	return fn(workCtx)
}

func (s *Service) prepareImportItems(ctx context.Context, rows []xlsx.ImportUserRow) ([]preparedImportItem, []int, error) {
	items := make([]preparedImportItem, len(rows))
	hashIndices := make([]int, 0, len(rows))
	seenAccounts := make(map[string]struct{}, len(rows))

	for i, raw := range rows {
		account := strings.TrimSpace(raw.Account)
		if account == "" {
			return nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("row %d: account is required", i+1))
		}
		if _, dup := seenAccounts[account]; dup {
			return nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("duplicate account %q in import batch", account))
		}
		seenAccounts[account] = struct{}{}

		existing, err := s.users.GetByAccount(ctx, account)
		if err != nil {
			if !errs.IsCode(err, errs.RecordNotFoundError) && !errs.IsCode(err, errs.NotFoundAccountErr) {
				return nil, nil, err
			}
			existing = nil
		}

		needHash := false
		if existing == nil {
			if err := validateImportPassword(raw.Password, true); err != nil {
				return nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("row %d (%s): %s", i+1, account, err.Msg()))
			}
			needHash = true
		} else if raw.Password != "" {
			if err := validateImportPassword(raw.Password, false); err != nil {
				return nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("row %d (%s): %s", i+1, account, err.Msg()))
			}
			needHash = true
		}

		if err := urlguard.ValidateAvatarURL(raw.AvatarURL); err != nil {
			return nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("row %d (%s): %s", i+1, account, err.Error()))
		}

		items[i] = preparedImportItem{
			row:      raw,
			account:  account,
			deptPath: normalizeSlashPath(raw.Department),
			isLeader: parseLeaderFlag(raw.IsLeader),
			existing: existing,
		}
		if needHash {
			hashIndices = append(hashIndices, i)
		}
	}
	return items, hashIndices, nil
}

func validateImportPassword(plain string, required bool) errs.CodeError {
	if plain == "" {
		if required {
			return errs.ErrArgs.WrapMsg("password is required for new user")
		}
		return nil
	}
	if len(plain) < password.MinLengthBytes || len(plain) > password.MaxLengthBytes {
		return errs.ErrArgs.WrapMsg("password length must be between 6 and 72 bytes")
	}
	return nil
}

func (s *Service) hashImportPasswords(ctx context.Context, items []preparedImportItem, hashIndices []int) error {
	if len(hashIndices) == 0 {
		return nil
	}

	poolCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(hashIndices))
	for _, idx := range hashIndices {
		jobs <- idx
	}
	close(jobs)

	workers := min(s.bcryptWorkers, len(hashIndices))
	var (
		wg       sync.WaitGroup
		firstErr error
		errOnce  sync.Once
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		safe.Go(poolCtx, s.log, "admin.import_bcrypt_worker", nil, func(context.Context) {
			defer wg.Done()
			for idx := range jobs {
				if poolCtx.Err() != nil {
					return
				}
				hashed, err := s.hashFunc(items[idx].row.Password)
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				items[idx].hashedPassword = hashed
			}
		})
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// Stores supporting batch imports can reuse the locked snapshot for every row.
type catalogDepartmentStore interface {
	EnsureDepartmentPathInCatalog(context.Context, string, *repo.DepartmentCatalog) ([]*model.OrgDepartment, error)
}

func (s *Service) resolveImportDepartment(
	ctx context.Context,
	normalizedPath string,
	catalog *repo.DepartmentCatalog,
	markDirty func(),
) (*model.OrgDepartment, bool, error) {
	prefix, missing, err := catalog.Resolve(normalizedPath)
	if err != nil {
		return nil, false, err
	}
	needsWrite := len(missing) > 0
	for _, d := range prefix {
		needsWrite = needsWrite || d.DeptCode == ""
	}
	if !needsWrite && len(prefix) > 0 {
		return prefix[len(prefix)-1], false, nil
	}

	markDirty()
	var depts []*model.OrgDepartment
	if store, ok := s.contacts.(catalogDepartmentStore); ok {
		depts, err = store.EnsureDepartmentPathInCatalog(ctx, normalizedPath, catalog)
	} else {
		names := make([]string, 0, len(prefix)+len(missing))
		for _, d := range prefix {
			names = append(names, d.Name)
		}
		depts, err = s.contacts.EnsureDepartmentPath(ctx, strings.Join(append(names, missing...), "/"))
	}
	if err != nil {
		return nil, false, err
	}
	if len(depts) == 0 || len(depts) != len(prefix)+len(missing) {
		return nil, false, errs.ErrInternalServer.WrapMsg("incomplete department path")
	}
	for i, d := range depts {
		if d == nil || d.DeptID == "" || (i < len(prefix) && d.DeptID != prefix[i].DeptID) ||
			(i >= len(prefix) && catalog.ByID(d.DeptID) != nil) {
			return nil, false, errs.ErrInternalServer.WrapMsg("department identity conflict")
		}
		catalog.Add(d)
	}
	return depts[len(depts)-1], len(missing) > 0, nil
}

func (s *Service) createImportedUser(
	ctx context.Context,
	item *preparedImportItem,
	deptIDs []string,
	deptNames []string,
	ensureOrgCode func() (string, error),
	markDirty func(),
	txEffects *importTxEffects,
) (string, error) {
	userID, err := s.users.NextUserID(ctx)
	if err != nil {
		return "", err
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return "", errs.ErrInternalServer.WrapMsg("allocated userID is empty")
	}

	var empNo string
	var orgCode string
	if len(deptIDs) > 0 {
		empNo = strings.TrimSpace(item.row.EmployeeNo)
		if empNo == "" {
			empNo, err = s.contacts.AllocateEmployeeNo(ctx)
			if err != nil {
				return "", err
			}
		}
		orgCode, err = ensureOrgCode()
		if err != nil {
			return "", err
		}
	}

	nickname := strings.TrimSpace(item.row.Nickname)
	if nickname == "" {
		nickname = item.account
	}
	now := time.Now().UnixMilli()
	u := &model.User{
		UserID:         userID,
		Account:        item.account,
		Nickname:       nickname,
		Password:       item.hashedPassword,
		SaltValue:      "",
		EmployeeNo:     empNo,
		Email:          strings.TrimSpace(item.row.Email),
		Phone:          strings.TrimSpace(item.row.Phone),
		JobTitle:       truncateRunes(item.row.JobTitle, maxJobTitleRunes),
		Signature:      truncateRunes(item.row.Signature, maxSignatureRunes),
		AvatarURL:      strings.TrimSpace(item.row.AvatarURL),
		PrimaryDeptIDs: append([]string(nil), deptIDs...),
		Status:         model.UserStatusActive,
		AuthEpoch:      1,
		UpdatedAt:      now,
	}
	u.SearchTokens = model.BuildSearchTokens(u, deptNames...)

	if err := s.users.Create(ctx, []*model.User{u}); err != nil {
		if errs.IsCode(err, errs.DuplicateKeyError) {
			return "", errs.ErrRegisteredAlready.WrapMsg("account already registered")
		}
		return "", err
	}
	if len(deptIDs) > 0 {
		markDirty()
		if err := s.contacts.SetUserDepartments(ctx, userID, deptIDs, item.isLeader); err != nil {
			return "", err
		}
		rec := &model.OrgEmployeeRecord{
			RecordID:   "emprec_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16],
			OrgCode:    orgCode,
			EmployeeNo: empNo,
			UserID:     userID,
			Account:    u.Account,
			Nickname:   u.Nickname,
			JobTitle:   u.JobTitle,
			DeptNames:  append([]string(nil), deptNames...),
			Status:     model.OrgEmployeeStatusActive,
			JoinedAt:   now,
		}
		if err := s.contacts.CreateEmployeeRecord(ctx, rec); err != nil {
			return "", err
		}
	}

	if txEffects != nil {
		txEffects.invalidateIDs = append(txEffects.invalidateIDs, userID)
		txEffects.invalidateAccts = append(txEffects.invalidateAccts, u.Account)
		txEffects.registeredCount++
	} else {
		s.metrics.IncUserRegistered()
	}
	return userID, nil
}

func (s *Service) updateImportedUser(
	ctx context.Context,
	item *preparedImportItem,
	deptIDs []string,
	deptNames []string,
	catalog *repo.DepartmentCatalog,
	ensureOrgCode func() (string, error),
	markDirty func(),
	txEffects *importTxEffects,
) (string, error) {
	u := *item.existing
	updateFields := make(map[string]any, 10)

	if v := strings.TrimSpace(item.row.Nickname); v != "" {
		u.Nickname = v
		updateFields["nickname"] = v
	}
	if v := strings.TrimSpace(item.row.Email); v != "" {
		u.Email = v
		updateFields["email"] = v
	}
	if v := strings.TrimSpace(item.row.Phone); v != "" {
		u.Phone = v
		updateFields["phone"] = v
	}
	if v := truncateRunes(item.row.JobTitle, maxJobTitleRunes); v != "" {
		u.JobTitle = v
		updateFields["job_title"] = v
	}
	if v := truncateRunes(item.row.Signature, maxSignatureRunes); v != "" {
		u.Signature = v
		updateFields["signature"] = v
	}
	if v := strings.TrimSpace(item.row.AvatarURL); v != "" {
		u.AvatarURL = v
		updateFields["avatar_url"] = v
	}

	wasInOrg := len(u.PrimaryDeptIDs) > 0
	if !wasInOrg {
		if existingMemberships, mErr := s.contacts.ListUserDepartments(ctx, u.UserID); mErr == nil && len(existingMemberships) > 0 {
			wasInOrg = true
		}
	}
	nowInOrg := wasInOrg || len(deptIDs) > 0

	// Align with org/wal.go employee record state machine:
	// - Entering or re-entering org (!wasInOrg && len(deptIDs) > 0), or backfilling missing employeeNo for an active org member:
	//   allocate a brand-new employeeNo (never reusing a removed employee's archived employeeNo) and create a new Active record.
	// - Staying in org (wasInOrg): refresh the existing Active employee record.
	// - External non-org user remaining outside org (!wasInOrg && len(deptIDs) == 0): do not allocate employeeNo or create org record.
	needCreateRecord := false
	if (!wasInOrg && len(deptIDs) > 0) || (wasInOrg && strings.TrimSpace(u.EmployeeNo) == "") {
		prevEmpNo := strings.TrimSpace(u.EmployeeNo)
		empNo := strings.TrimSpace(item.row.EmployeeNo)
		if empNo == "" || (prevEmpNo != "" && empNo == prevEmpNo) {
			var err error
			empNo, err = s.contacts.AllocateEmployeeNo(ctx)
			if err != nil {
				return "", err
			}
		}
		u.EmployeeNo = empNo
		updateFields["employee_no"] = empNo
		needCreateRecord = true
	}

	if len(deptIDs) > 0 {
		markDirty()
		if err := s.contacts.SetUserDepartments(ctx, u.UserID, deptIDs, item.isLeader); err != nil {
			return "", err
		}
		u.PrimaryDeptIDs = append([]string(nil), deptIDs...)
		updateFields["primary_dept_ids"] = u.PrimaryDeptIDs
	}

	tokenDeptNames := deptNames
	if len(tokenDeptNames) == 0 && len(u.PrimaryDeptIDs) > 0 {
		for _, id := range u.PrimaryDeptIDs {
			if dept := catalog.ByID(id); dept != nil && dept.Name != "" {
				tokenDeptNames = append(tokenDeptNames, dept.Name)
			}
		}
	}
	u.SearchTokens = model.BuildSearchTokens(&u, tokenDeptNames...)
	updateFields["search_tokens"] = u.SearchTokens

	if err := s.users.UpdateProfile(ctx, u.UserID, u.Account, updateFields); err != nil {
		return "", err
	}
	if txEffects != nil {
		txEffects.invalidateIDs = append(txEffects.invalidateIDs, u.UserID)
		txEffects.invalidateAccts = append(txEffects.invalidateAccts, u.Account)
	}
	if item.hashedPassword != "" {
		epoch, err := s.users.UpdatePassword(ctx, u.UserID, u.Account, item.hashedPassword)
		if err != nil {
			return "", err
		}
		if txEffects != nil {
			txEffects.passwordChanged = append(txEffects.passwordChanged, passwordChangeEffect{
				userID:  u.UserID,
				account: u.Account,
				epoch:   epoch,
			})
		} else {
			if s.rdb != nil {
				if delErr := s.rdb.Del(ctx, redisrepo.AdminTokenKey(u.UserID)).Err(); delErr != nil {
					s.log.Warn("delete admin token on imported user password update failed",
						zap.String("userID", u.UserID),
						zap.Error(delErr),
					)
				}
			}
			if s.auth != nil {
				if _, rErr := s.auth.RevokeAllUserSessions(ctx, &dto.RevokeAllUserSessionsReq{
					UserID:    u.UserID,
					Reason:    model.RevokeReasonPasswordChanged,
					BumpEpoch: false,
				}); rErr != nil {
					return "", rErr
				}
			}
		}
	}

	if needCreateRecord {
		orgCode, err := ensureOrgCode()
		if err != nil {
			return "", err
		}
		rec := &model.OrgEmployeeRecord{
			RecordID:   "emprec_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16],
			OrgCode:    orgCode,
			EmployeeNo: u.EmployeeNo,
			UserID:     u.UserID,
			Account:    u.Account,
			Nickname:   u.Nickname,
			JobTitle:   u.JobTitle,
			DeptNames:  append([]string(nil), tokenDeptNames...),
			Status:     model.OrgEmployeeStatusActive,
			JoinedAt:   time.Now().UnixMilli(),
		}
		markDirty()
		if err := s.contacts.CreateEmployeeRecord(ctx, rec); err != nil {
			return "", err
		}
	} else if nowInOrg {
		markDirty()
		if err := s.contacts.UpdateActiveEmployeeRecord(ctx, u.UserID, u.Nickname, u.JobTitle, deptNames); err != nil {
			return "", err
		}
	}

	return u.UserID, nil
}

func normalizeSlashPath(raw string) string {
	parts := strings.Split(strings.TrimSpace(raw), "/")
	cleaned := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	return strings.Join(cleaned, "/")
}

func parseLeaderFlag(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	return strings.EqualFold(trimmed, "true") || trimmed == "1"
}

func truncateRunes(raw string, maxLen int) string {
	trimmed := strings.TrimSpace(raw)
	if maxLen <= 0 || trimmed == "" {
		return trimmed
	}
	runes := []rune(trimmed)
	if len(runes) <= maxLen {
		return trimmed
	}
	return string(runes[:maxLen])
}
