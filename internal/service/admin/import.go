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
	"github.com/a980374208/cohavora-server/internal/pkg/xlsx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	maxJobTitleRunes  = 64
	maxSignatureRunes = 128
)

type preparedImportItem struct {
	row            xlsx.ImportUserRow
	account        string
	deptPath       string
	isLeader       bool
	existing       *model.User
	hashedPassword string
}

type deptResolveEntry struct {
	leafDeptID   string
	leafDeptName string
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

	items, hashIndices, err := s.prepareImportItems(ctx, rows)
	if err != nil {
		return nil, err
	}
	if err := s.hashImportPasswords(ctx, items, hashIndices); err != nil {
		return nil, err
	}

	existingDeptIDs, deptNameByID := s.loadDepartmentCatalog(ctx)
	deptCache := make(map[string]deptResolveEntry)
	var (
		orgCode          string
		createdUserIDs   []string
		updatedUserIDs   []string
		createdDeptPaths []string
	)

	ensureOrgCode := func() (string, error) {
		if orgCode != "" {
			return orgCode, nil
		}
		code, codeErr := s.contacts.EnsureOrgCode(ctx)
		if codeErr != nil {
			return "", codeErr
		}
		orgCode = code
		return orgCode, nil
	}

	for i := range items {
		item := &items[i]
		var (
			deptIDs   []string
			deptNames []string
		)
		if item.deptPath != "" {
			resolved, created, deptErr := s.resolveImportDepartment(ctx, item.deptPath, existingDeptIDs, deptNameByID, deptCache)
			if deptErr != nil {
				return nil, deptErr
			}
			if created {
				createdDeptPaths = append(createdDeptPaths, item.deptPath)
			}
			if resolved.leafDeptID != "" {
				deptIDs = []string{resolved.leafDeptID}
			}
			if resolved.leafDeptName != "" {
				deptNames = []string{resolved.leafDeptName}
			}
		}

		if item.existing == nil {
			uid, createErr := s.createImportedUser(ctx, item, deptIDs, deptNames, ensureOrgCode)
			if createErr != nil {
				return nil, createErr
			}
			createdUserIDs = append(createdUserIDs, uid)
		} else {
			uid, updateErr := s.updateImportedUser(ctx, item, deptIDs, deptNames, deptNameByID, ensureOrgCode)
			if updateErr != nil {
				return nil, updateErr
			}
			updatedUserIDs = append(updatedUserIDs, uid)
		}
	}

	newVer, err := s.contacts.BumpOrgTreeVersion(ctx, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}

	var notifiedTo int64
	if s.eventHub != nil {
		if pubErr := s.eventHub.PublishOrgTreeUpdated(ctx, newVer); pubErr != nil {
			s.log.Warn("publish org tree updated failed after import", zap.Int64("treeVersion", newVer), zap.Error(pubErr))
		} else {
			notifiedTo = newVer
		}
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
		go func() {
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
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (s *Service) loadDepartmentCatalog(ctx context.Context) (map[string]struct{}, map[string]string) {
	existingIDs := make(map[string]struct{})
	nameByID := make(map[string]string)
	depts, _, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return existingIDs, nameByID
	}
	for _, d := range depts {
		if d == nil || d.DeptID == "" {
			continue
		}
		existingIDs[d.DeptID] = struct{}{}
		nameByID[d.DeptID] = d.Name
	}
	return existingIDs, nameByID
}

func (s *Service) resolveImportDepartment(
	ctx context.Context,
	normalizedPath string,
	existingDeptIDs map[string]struct{},
	deptNameByID map[string]string,
	cache map[string]deptResolveEntry,
) (entry deptResolveEntry, newlyCreated bool, err error) {
	if cached, ok := cache[normalizedPath]; ok {
		return cached, false, nil
	}
	depts, err := s.contacts.EnsureDepartmentPath(ctx, normalizedPath)
	if err != nil {
		return deptResolveEntry{}, false, err
	}
	for _, d := range depts {
		if d == nil || d.DeptID == "" {
			continue
		}
		if _, existed := existingDeptIDs[d.DeptID]; !existed {
			newlyCreated = true
			existingDeptIDs[d.DeptID] = struct{}{}
		}
		deptNameByID[d.DeptID] = d.Name
	}
	if len(depts) > 0 && depts[len(depts)-1] != nil {
		leaf := depts[len(depts)-1]
		entry = deptResolveEntry{
			leafDeptID:   leaf.DeptID,
			leafDeptName: leaf.Name,
		}
	}
	cache[normalizedPath] = entry
	return entry, newlyCreated, nil
}

func (s *Service) createImportedUser(
	ctx context.Context,
	item *preparedImportItem,
	deptIDs []string,
	deptNames []string,
	ensureOrgCode func() (string, error),
) (string, error) {
	userID, err := s.users.NextUserID(ctx)
	if err != nil {
		return "", err
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return "", errs.ErrInternalServer.WrapMsg("allocated userID is empty")
	}

	empNo := strings.TrimSpace(item.row.EmployeeNo)
	if empNo == "" {
		empNo, err = s.contacts.AllocateEmployeeNo(ctx)
		if err != nil {
			return "", err
		}
	}
	orgCode, err := ensureOrgCode()
	if err != nil {
		return "", err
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
		if err := s.contacts.SetUserDepartments(ctx, userID, deptIDs, item.isLeader); err != nil {
			return "", err
		}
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

	s.metrics.IncUserRegistered()
	return userID, nil
}

func (s *Service) updateImportedUser(
	ctx context.Context,
	item *preparedImportItem,
	deptIDs []string,
	deptNames []string,
	deptNameByID map[string]string,
	ensureOrgCode func() (string, error),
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

	allocatedNewEmpNo := false
	if strings.TrimSpace(u.EmployeeNo) == "" {
		empNo := strings.TrimSpace(item.row.EmployeeNo)
		if empNo == "" {
			var err error
			empNo, err = s.contacts.AllocateEmployeeNo(ctx)
			if err != nil {
				return "", err
			}
		}
		u.EmployeeNo = empNo
		updateFields["employee_no"] = empNo
		allocatedNewEmpNo = true
	}

	if len(deptIDs) > 0 {
		if err := s.contacts.SetUserDepartments(ctx, u.UserID, deptIDs, item.isLeader); err != nil {
			return "", err
		}
		u.PrimaryDeptIDs = append([]string(nil), deptIDs...)
		updateFields["primary_dept_ids"] = u.PrimaryDeptIDs
	}

	tokenDeptNames := deptNames
	if len(tokenDeptNames) == 0 && len(u.PrimaryDeptIDs) > 0 {
		for _, id := range u.PrimaryDeptIDs {
			if name := deptNameByID[id]; name != "" {
				tokenDeptNames = append(tokenDeptNames, name)
			}
		}
	}
	u.SearchTokens = model.BuildSearchTokens(&u, tokenDeptNames...)
	updateFields["search_tokens"] = u.SearchTokens

	if err := s.users.UpdateProfile(ctx, u.UserID, u.Account, updateFields); err != nil {
		return "", err
	}
	if item.hashedPassword != "" {
		if _, err := s.users.UpdatePassword(ctx, u.UserID, u.Account, item.hashedPassword); err != nil {
			return "", err
		}
	}

	if allocatedNewEmpNo {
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
		if err := s.contacts.CreateEmployeeRecord(ctx, rec); err != nil {
			return "", err
		}
	} else {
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
