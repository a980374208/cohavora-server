// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package org

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/logger"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func truncateRunes(s string, maxLen int) string {
	r := []rune(strings.TrimSpace(s))
	if len(r) > maxLen {
		return string(r[:maxLen])
	}
	return string(r)
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

const orgUserCursorPageSize int64 = 2000

func (s *service) listOrgUsers(ctx context.Context) ([]*model.User, error) {
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user storage unavailable")
	}
	if scanner, ok := s.users.(repo.UserCursorScanner); ok {
		var users []*model.User
		afterUserID := ""
		for {
			page, err := scanner.ListAfterUserID(ctx, afterUserID, orgUserCursorPageSize)
			if err != nil {
				return nil, err
			}
			if len(page) == 0 {
				return users, nil
			}
			lastID := afterUserID
			for _, user := range page {
				if user == nil || user.UserID == "" {
					continue
				}
				if lastID != "" && user.UserID <= lastID {
					return nil, errs.ErrInternalServer.WrapMsg("non-monotonic user cursor order while reading organization")
				}
				lastID = user.UserID
				users = append(users, user)
			}
			if lastID == afterUserID || int64(len(page)) < orgUserCursorPageSize {
				return users, nil
			}
			afterUserID = lastID
		}
	}

	const pageSize int64 = 1000
	var users []*model.User
	seen := make(map[string]struct{})
	var offset int64
	for {
		page, total, err := s.users.ListAll(ctx, "", offset, pageSize)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return users, nil
		}
		for _, user := range page {
			if user == nil || user.UserID == "" {
				continue
			}
			if _, duplicate := seen[user.UserID]; duplicate {
				continue
			}
			seen[user.UserID] = struct{}{}
			users = append(users, user)
		}
		offset += int64(len(page))
		if int64(len(page)) < pageSize || (total > 0 && offset >= total) {
			return users, nil
		}
	}
}

// buildOrgSnapshotData is strictly read-only: it NEVER allocates orgCode/deptCode/employeeNo or mutates storage.
func (s *service) buildOrgSnapshotData(ctx context.Context) (*OrgSnapshotResp, error) {
	if s.contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("contact storage unavailable")
	}
	depts, version, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	members, err := s.contacts.ListAllDepartmentMembers(ctx)
	if err != nil {
		return nil, err
	}
	users, err := s.listOrgUsers(ctx)
	if err != nil {
		return nil, err
	}

	var orgCode string
	if len(depts) > 0 {
		orgCode, err = s.contacts.GetOrgCode(ctx)
		if err != nil {
			return nil, err
		}
	}

	deptList := make([]OrgDeptPayload, 0, len(depts))
	validDepts := make(map[string]struct{}, len(depts))
	for _, d := range depts {
		validDepts[d.DeptID] = struct{}{}
		deptList = append(deptList, OrgDeptPayload{
			DeptID:           d.DeptID,
			DeptCode:         d.DeptCode,
			ParentID:         d.ParentID,
			Name:             d.Name,
			AncestorPath:     d.AncestorPath,
			SortOrder:        d.SortOrder,
			MemberVisibility: model.NormalizeDeptMemberVisibility(d.MemberVisibility),
			Version:          d.Version,
		})
	}

	memberList := make([]OrgMemberPayload, 0, len(members))
	userInOrg := make(map[string][]string)
	for _, m := range members {
		if _, ok := validDepts[m.DeptID]; !ok {
			continue
		}
		memberList = append(memberList, OrgMemberPayload{
			DeptID:    m.DeptID,
			UserID:    m.UserID,
			IsLeader:  m.IsLeader,
			SortOrder: m.SortOrder,
		})
		userInOrg[m.UserID] = append(userInOrg[m.UserID], m.DeptID)
	}

	userList := make([]AdminUserPayload, 0, len(users))
	for _, u := range users {
		deptsForUser := userInOrg[u.UserID]
		if deptsForUser == nil {
			deptsForUser = []string{}
		}
		userList = append(userList, AdminUserPayload{
			UserID:         u.UserID,
			Account:        u.Account,
			Nickname:       u.Nickname,
			EmployeeNo:     u.EmployeeNo,
			Email:          u.Email,
			Phone:          u.Phone,
			JobTitle:       u.JobTitle,
			Signature:      u.Signature,
			PrimaryDeptIDs: deptsForUser,
			InOrgDirectory: len(deptsForUser) > 0,
			Status:         u.Status,
		})
	}

	rawRecs, err := s.contacts.ListAllEmployeeRecords(ctx)
	if err != nil {
		return nil, err
	}
	recordList := make([]OrgEmployeeRecordPayload, 0, len(rawRecs))
	for _, rec := range rawRecs {
		recordList = append(recordList, OrgEmployeeRecordPayload{
			RecordID:         rec.RecordID,
			OrgCode:          rec.OrgCode,
			EmployeeNo:       rec.EmployeeNo,
			UserID:           rec.UserID,
			Account:          rec.Account,
			Nickname:         rec.Nickname,
			JobTitle:         rec.JobTitle,
			DeptNames:        append([]string(nil), rec.DeptNames...),
			Status:           rec.Status,
			JoinedAtMs:       rec.JoinedAt,
			RemovedAtMs:      rec.RemovedAt,
			RemovedReason:    rec.RemovedReason,
			RemovedByAccount: rec.RemovedByAccount,
		})
	}

	orgTreeMemberCounts, err := s.contacts.GetOrgTreeMemberCounts(ctx)
	if err != nil {
		return nil, err
	}
	crossDepartmentProfileDetails, err := s.contacts.GetCrossDepartmentProfileDetails(ctx)
	if err != nil {
		return nil, err
	}
	memberVisibility, err := s.contacts.GetOrgMemberVisibility(ctx)
	if err != nil {
		memberVisibility = model.OrgMemberVisibilityAll
	}
	memberVisibility = model.NormalizeOrgMemberVisibility(memberVisibility)

	return &OrgSnapshotResp{
		OrgCode:                       orgCode,
		TreeVersion:                   version,
		MemberVisibility:              memberVisibility,
		CrossDepartmentProfileDetails: crossDepartmentProfileDetails,
		OrgTreeMemberCounts:           orgTreeMemberCounts,
		Departments:                   deptList,
		Members:                       memberList,
		Users:                         userList,
		EmployeeRecords:               recordList,
	}, nil
}

// NormalizeOrgSnapshotInput validates department hierarchy, remaps `tmp_` IDs, detects cycles,
// computes canonical ancestor paths, and deduplicates member edges.
func NormalizeOrgSnapshotInput(
	rawDepts []OrgDeptPayload,
	rawMembers []OrgMemberPayload,
	version int64,
) ([]*model.OrgDepartment, []*model.UserDepartmentMember, map[string]string, error) {
	idRemap := make(map[string]string, len(rawDepts))
	deptByID := make(map[string]*model.OrgDepartment, len(rawDepts))
	ordered := make([]*model.OrgDepartment, 0, len(rawDepts))

	// First pass: assign stable department IDs (remap client-generated tmp_ IDs).
	for _, d := range rawDepts {
		rawID := strings.TrimSpace(d.DeptID)
		name := strings.TrimSpace(d.Name)
		if name == "" || len([]rune(name)) > 64 {
			return nil, nil, nil, errs.ErrArgs.WrapMsg("department name must be 1..64 characters")
		}
		finalID := rawID
		if finalID == "" || strings.HasPrefix(finalID, "tmp_") {
			finalID = "dept_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
		}
		if rawID != "" {
			if _, dup := idRemap[rawID]; dup {
				return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("duplicate department ID %q", rawID))
			}
			idRemap[rawID] = finalID
		}
		if _, dup := deptByID[finalID]; dup {
			return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("duplicate department ID %q", finalID))
		}
		doc := &model.OrgDepartment{
			DeptID:           finalID,
			ParentID:         strings.TrimSpace(d.ParentID),
			Name:             name,
			SortOrder:        d.SortOrder,
			MemberVisibility: model.NormalizeDeptMemberVisibility(strings.TrimSpace(d.MemberVisibility)),
			Version:          version,
		}
		deptByID[finalID] = doc
		ordered = append(ordered, doc)
	}

	// Second pass: remap parentIDs, validate parent existence, and enforce sibling name uniqueness.
	siblingNames := make(map[string]struct{}, len(ordered))
	for _, d := range ordered {
		if d.ParentID != "" {
			if mapped, ok := idRemap[d.ParentID]; ok {
				d.ParentID = mapped
			}
			if d.ParentID == d.DeptID {
				return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("department %q cannot be its own parent", d.Name))
			}
			if _, ok := deptByID[d.ParentID]; !ok {
				return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("department %q references missing parent %q", d.Name, d.ParentID))
			}
		}
		sibKey := d.ParentID + "\x00" + strings.ToLower(d.Name)
		if _, dup := siblingNames[sibKey]; dup {
			return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("duplicate sibling department name %q", d.Name))
		}
		siblingNames[sibKey] = struct{}{}
	}

	// Third pass: detect cycles and compute canonical ancestor_path ("/" or "/root/sub/").
	var computePath func(id string, visiting map[string]bool) (string, error)
	computed := make(map[string]string, len(ordered))
	computePath = func(id string, visiting map[string]bool) (string, error) {
		if p, ok := computed[id]; ok {
			return p, nil
		}
		if visiting[id] {
			return "", errs.ErrArgs.WrapMsg("department hierarchy contains a cycle")
		}
		visiting[id] = true
		d := deptByID[id]
		var path string
		if d.ParentID == "" {
			path = "/"
		} else {
			parentAnc, err := computePath(d.ParentID, visiting)
			if err != nil {
				return "", err
			}
			path = parentAnc + d.ParentID + "/"
		}
		delete(visiting, id)
		computed[id] = path
		d.AncestorPath = path
		return path, nil
	}
	for _, d := range ordered {
		if _, err := computePath(d.DeptID, make(map[string]bool)); err != nil {
			return nil, nil, nil, err
		}
	}

	// Normalize and deduplicate members.
	seenPair := make(map[string]struct{}, len(rawMembers))
	members := make([]*model.UserDepartmentMember, 0, len(rawMembers))
	for _, m := range rawMembers {
		deptID := strings.TrimSpace(m.DeptID)
		if mapped, ok := idRemap[deptID]; ok {
			deptID = mapped
		}
		userID := strings.TrimSpace(m.UserID)
		if deptID == "" || userID == "" {
			continue
		}
		if _, ok := deptByID[deptID]; !ok {
			return nil, nil, nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("member references unknown department %q", deptID))
		}
		pairKey := deptID + "\x00" + userID
		if _, dup := seenPair[pairKey]; dup {
			continue
		}
		seenPair[pairKey] = struct{}{}
		members = append(members, &model.UserDepartmentMember{
			DeptID:    deptID,
			UserID:    userID,
			IsLeader:  m.IsLeader,
			SortOrder: m.SortOrder,
		})
	}

	return ordered, members, idRemap, nil
}

func (s *service) applyOrgChanges(
	ctx context.Context,
	operatorUserID string,
	operatorAccount string,
	req ApplyOrgSnapshotReq,
	compact bool,
) (appliedVersion int64, notified bool, updatedUsersCount int, remap map[string]string, err error) {
	if s.contacts == nil {
		return 0, false, 0, nil, errs.ErrInternalServer.WrapMsg("contact storage unavailable")
	}
	strictTx := s.strictTxRunner()
	if strictTx != nil {
		var (
			dirtyIDs   []string
			dirtyAccts []string
			replayed   bool
		)
		err = s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
			requestKey, kErr := orgRequestKey(req, compact)
			if kErr != nil {
				return kErr
			}
			recovered, recVer, rErr := s.resumeOrgWrite(lockCtx)
			if rErr != nil {
				return rErr
			}
			if recovered != nil && recovered.RequestKey == requestKey {
				appliedVersion = recVer
				updatedUsersCount = recovered.updatedUsers()
				remap = recovered.Remap
				replayed = true
				return nil
			}
			if recovered != nil {
				postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				_ = s.publishOrgTreeUpdated(postCtx, recVer)
				cancel()
			}
			return strictTx.TransactionStrict(lockCtx, func(txCtx context.Context) error {
				appliedVersion = 0
				updatedUsersCount = 0
				remap = nil
				dirtyIDs = nil
				dirtyAccts = nil

				plan, prevVersion, pErr := s.prepareOrgWritePlan(txCtx, requestKey, operatorUserID, operatorAccount, req, compact)
				if pErr != nil {
					return pErr
				}
				fenceDB, hasFence := s.contacts.(repo.OrgFenceDB)
				if hasFence {
					fencedVer, fErr := fenceDB.ClaimOrgWriteFence(txCtx, prevVersion, req.ExpectedVersion != nil, plan.Version)
					if fErr != nil {
						return fErr
					}
					plan.Version = fencedVer
					for _, d := range plan.Departments {
						if d != nil {
							d.Version = fencedVer
							d.UpdatedAt = fencedVer
						}
					}
				}
				for _, w := range plan.Users {
					if uErr := s.applyOrgUser(txCtx, w); uErr != nil {
						return fmt.Errorf("apply organization user write: %w", uErr)
					}
					if w.Tokens != nil {
						dirtyIDs = append(dirtyIDs, w.UserID)
						dirtyAccts = append(dirtyAccts, w.Account)
					}
				}
				if sErr := s.saveOrgSettings(txCtx, ApplyOrgSnapshotReq{
					MemberVisibility:              plan.Visibility,
					CrossDepartmentProfileDetails: plan.WorkDetails,
					OrgTreeMemberCounts:           plan.TreeCounts,
				}); sErr != nil {
					return sErr
				}
				if plan.Replace {
					if hasFence {
						if rErr := fenceDB.ReplaceOrgSnapshotFenced(txCtx, plan.Departments, plan.Members, plan.Version); rErr != nil {
							return rErr
						}
					} else {
						v, rErr := s.contacts.ReplaceOrgSnapshot(txCtx, plan.Departments, plan.Members, plan.Version)
						if rErr != nil {
							return rErr
						}
						plan.Version = v
					}
				} else if !hasFence {
					v, bErr := s.contacts.BumpOrgTreeVersion(txCtx, plan.Version)
					if bErr != nil {
						return bErr
					}
					plan.Version = v
				}
				appliedVersion = plan.Version
				updatedUsersCount = plan.updatedUsers()
				remap = plan.Remap
				return nil
			})
		})
		if err != nil {
			return 0, false, 0, nil, err
		}
		postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if !replayed && len(dirtyIDs) > 0 {
			if inv, ok := s.users.(repo.UserCacheInvalidator); ok {
				inv.InvalidateUsers(postCtx, dirtyIDs, dirtyAccts)
			}
		}
		notified = s.publishOrgTreeUpdated(postCtx, appliedVersion)
		return appliedVersion, notified, updatedUsersCount, remap, nil
	}

	err = s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
		var innerErr error
		appliedVersion, notified, updatedUsersCount, remap, innerErr = s.applyOrgChangesLocked(lockCtx, operatorUserID, operatorAccount, req, compact)
		return innerErr
	})
	return appliedVersion, notified, updatedUsersCount, remap, err
}

func (s *service) applyOrgChangesLocked(
	ctx context.Context,
	operatorUserID string,
	operatorAccount string,
	req ApplyOrgSnapshotReq,
	compact bool,
) (appliedVersion int64, notified bool, updatedUsersCount int, remap map[string]string, err error) {
	requestKey, err := orgRequestKey(req, compact)
	if err != nil {
		return 0, false, 0, nil, err
	}
	recovered, version, err := s.resumeOrgWrite(ctx)
	if err != nil {
		return 0, false, 0, nil, err
	}
	if recovered != nil && recovered.RequestKey == requestKey {
		notified := s.publishOrgTreeUpdated(ctx, version)
		return version, notified, recovered.updatedUsers(), recovered.Remap, nil
	}
	if recovered != nil {
		_ = s.publishOrgTreeUpdated(ctx, version)
	}

	plan, _, err := s.prepareOrgWritePlan(ctx, requestKey, operatorUserID, operatorAccount, req, compact)
	if err != nil {
		return 0, false, 0, nil, err
	}
	return s.commitOrgWrite(ctx, plan)
}

func (s *service) prepareOrgWritePlan(
	ctx context.Context,
	requestKey string,
	operatorUserID string,
	operatorAccount string,
	req ApplyOrgSnapshotReq,
	compact bool,
) (*OrgWritePlan, int64, error) {
	prevDepts, prevVersion, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, 0, err
	}
	if req.ExpectedVersion != nil {
		if *req.ExpectedVersion != prevVersion {
			return nil, 0, repo.ErrOrgWriteSuperseded
		}
	} else if compact {
		return nil, 0, errs.ErrArgs.WrapMsg("expectedVersion is required")
	}

	newVersion := max(prevVersion+1, time.Now().UnixMilli())
	plan := &OrgWritePlan{
		RequestKey:  requestKey,
		Version:     newVersion,
		Visibility:  req.MemberVisibility,
		WorkDetails: req.CrossDepartmentProfileDetails,
		TreeCounts:  req.OrgTreeMemberCounts,
	}
	if plan.Visibility != nil {
		visibility := strings.TrimSpace(*plan.Visibility)
		if visibility != model.OrgMemberVisibilityAll && visibility != model.OrgMemberVisibilityOwnDept {
			return nil, 0, errs.ErrArgs.WrapMsg("memberVisibility must be 'all' or 'own_dept'")
		}
	}
	if compact && req.Departments == nil && req.Members == nil && len(req.UserUpdates) == 0 {
		if req.MemberVisibility == nil && req.CrossDepartmentProfileDetails == nil && req.OrgTreeMemberCounts == nil {
			return nil, 0, errs.ErrArgs.WrapMsg("an organization change is required")
		}
		return plan, prevVersion, nil
	}
	if compact && (req.Departments == nil || req.Members == nil) {
		return nil, 0, errs.ErrArgs.WrapMsg("departments and members are both required for tree changes")
	}

	depts, members, remap, err := NormalizeOrgSnapshotInput(req.Departments, req.Members, newVersion)
	if err != nil {
		return nil, 0, err
	}

	// Load previous departments and members BEFORE replacement to accurately detect org join/leave transitions
	// and preserve immutable department codes.
	prevMembers, err := s.contacts.ListAllDepartmentMembers(ctx)
	if err != nil {
		return nil, 0, err
	}
	prevDeptCodeByID := make(map[string]string, len(prevDepts))
	prevDeptNameByID := make(map[string]string, len(prevDepts))
	for _, d := range prevDepts {
		prevDeptCodeByID[d.DeptID] = d.DeptCode
		prevDeptNameByID[d.DeptID] = d.Name
	}
	prevDeptsByUser := make(map[string][]string)
	for _, m := range prevMembers {
		if _, ok := prevDeptNameByID[m.DeptID]; ok {
			prevDeptsByUser[m.UserID] = append(prevDeptsByUser[m.UserID], m.DeptID)
		}
	}

	// Ensure immutable orgCode (O00001+) and department codes (D00001+, never reused).
	orgCode := ""
	if len(depts) > 0 || len(prevDepts) > 0 {
		code, err := s.contacts.EnsureOrgCode(ctx)
		if err != nil {
			return nil, 0, err
		}
		orgCode = code
	}
	for _, d := range depts {
		if existingCode := strings.TrimSpace(prevDeptCodeByID[d.DeptID]); existingCode != "" {
			d.DeptCode = existingCode
		} else {
			code, err := s.contacts.AllocateDeptCode(ctx)
			if err != nil {
				return nil, 0, err
			}
			d.DeptCode = code
		}
	}

	deptNameByID := make(map[string]string, len(depts))
	for _, d := range depts {
		deptNameByID[d.DeptID] = d.Name
	}
	newDeptsByUser := make(map[string][]string)
	for _, m := range members {
		newDeptsByUser[m.UserID] = append(newDeptsByUser[m.UserID], m.DeptID)
	}
	for uid := range newDeptsByUser {
		sort.Strings(newDeptsByUser[uid])
	}

	var users []*model.User
	var requiredUsers map[string]bool
	if compact {
		users, requiredUsers, err = s.loadChangedOrgUsers(ctx, prevDeptsByUser, newDeptsByUser, prevDeptNameByID, deptNameByID, req.UserUpdates)
	} else {
		users, err = s.listOrgUsers(ctx)
		requiredUsers = make(map[string]bool, len(newDeptsByUser))
		for uid := range newDeptsByUser {
			requiredUsers[uid] = true
		}
	}
	if err != nil {
		return nil, 0, err
	}
	userByID := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userByID[u.UserID] = u
		}
	}
	for uid := range requiredUsers {
		if u := userByID[uid]; u == nil || u.Status == model.UserStatusDisabled {
			return nil, 0, errs.ErrArgs.WrapMsg(fmt.Sprintf("user %q does not exist or is disabled", uid))
		}
	}

	// Map explicit founder jobTitle updates (employeeNo and personal fields are NOT writable here).
	userUpdateByID := make(map[string]AdminUserUpdateInput, len(req.UserUpdates))
	for _, upd := range req.UserUpdates {
		uid := strings.TrimSpace(upd.UserID)
		if uid != "" {
			if _, ok := userByID[uid]; ok {
				userUpdateByID[uid] = upd
			}
		}
	}

	plan.Replace = !compact || orgStructureChanged(prevDepts, depts, prevMembers, members)
	if plan.Replace {
		plan.Departments, plan.Members = depts, members
	}
	plan.Remap = remap

	now := time.Now().UnixMilli()
	for _, original := range users {
		value := *original
		u := &value
		write := OrgUserWrite{UserID: u.UserID, Account: u.Account, Nickname: u.Nickname}
		oldSorted := append([]string(nil), u.PrimaryDeptIDs...)
		sort.Strings(oldSorted)
		nextDepts := newDeptsByUser[u.UserID]
		if nextDepts == nil {
			nextDepts = []string{}
		}
		wasInOrg := len(prevDeptsByUser[u.UserID]) > 0
		nowInOrg := len(nextDepts) > 0
		deptsChanged := !stringSlicesEqual(oldSorted, nextDepts)

		updInput, hasJobUpd := userUpdateByID[u.UserID]

		if deptsChanged {
			u.PrimaryDeptIDs = nextDepts
			write.Departments = &nextDepts
		}
		jobTitleChanged := false
		if hasJobUpd && updInput.JobTitle != nil {
			jt := truncateRunes(*updInput.JobTitle, 64)
			if jt != u.JobTitle {
				u.JobTitle = jt
				write.Title = &jt
				jobTitleChanged = true
			}
		}

		deptNames := make([]string, 0, len(nextDepts))
		for _, did := range nextDepts {
			if nm := deptNameByID[did]; nm != "" {
				deptNames = append(deptNames, nm)
			}
		}

		// Handle org membership transitions & immutable never-reused employee number lifecycle:
		// 1. Entering or re-entering org (!wasInOrg && nowInOrg): always allocate a BRAND NEW employeeNo.
		// 2. Staying in org (wasInOrg && nowInOrg): keep existing employeeNo (or backfill if empty).
		// 3. Leaving org (wasInOrg && !nowInOrg): preserve employeeNo & profile on user, archive record + optional reason.
		if nowInOrg && (!wasInOrg || strings.TrimSpace(u.EmployeeNo) == "") {
			empNo, err := s.contacts.AllocateEmployeeNo(ctx)
			if err != nil {
				return nil, 0, err
			}
			u.EmployeeNo, write.EmployeeNo = empNo, empNo
			write.Create = &model.OrgEmployeeRecord{
				RecordID:   uuid.NewString(),
				OrgCode:    orgCode,
				EmployeeNo: empNo,
				UserID:     u.UserID,
				Account:    u.Account,
				Nickname:   u.Nickname,
				JobTitle:   u.JobTitle,
				DeptNames:  deptNames,
				Status:     model.OrgEmployeeStatusActive,
				JoinedAt:   now,
			}
		} else if wasInOrg && nowInOrg && (deptsChanged || jobTitleChanged || orgDepartmentRenamed(nextDepts, prevDeptNameByID, deptNameByID)) {
			write.Refresh = &OrgEmployeeUpdate{Title: u.JobTitle, Departments: deptNames}
		} else if wasInOrg && !nowInOrg {
			prevNames := []string{}
			for _, id := range prevDeptsByUser[u.UserID] {
				if name := prevDeptNameByID[id]; name != "" {
					prevNames = append(prevNames, name)
				}
			}
			record := &model.OrgEmployeeRecord{
				OrgCode:          orgCode,
				EmployeeNo:       u.EmployeeNo,
				UserID:           u.UserID,
				Account:          u.Account,
				Nickname:         u.Nickname,
				JobTitle:         u.JobTitle,
				DeptNames:        prevNames,
				Status:           model.OrgEmployeeStatusRemoved,
				RemovedAt:        now,
				RemovedReason:    truncateRunes(req.RemovalReasons[u.UserID], 300),
				RemovedByUserID:  operatorUserID,
				RemovedByAccount: operatorAccount,
				JoinedAt:         now,
			}
			records, err := s.contacts.ListUserEmployeeRecords(ctx, u.UserID)
			if err != nil {
				return nil, 0, err
			}
			found := false
			for _, old := range records {
				if old.Status == model.OrgEmployeeStatusActive {
					write.Remove = record
					found = true
					break
				}
				if old.EmployeeNo == u.EmployeeNo && u.EmployeeNo != "" {
					found = true
				}
			}
			if !found {
				if record.EmployeeNo == "" {
					employeeNo, err := s.contacts.AllocateEmployeeNo(ctx)
					if err != nil {
						return nil, 0, err
					}
					record.EmployeeNo, u.EmployeeNo, write.EmployeeNo = employeeNo, employeeNo, employeeNo
				}
				record.RecordID = uuid.NewString()
				write.Create = record
			}
		}
		if deptsChanged || jobTitleChanged || write.EmployeeNo != "" || nowInOrg {
			tokens := model.BuildSearchTokens(u, deptNames...)
			if deptsChanged || jobTitleChanged || write.EmployeeNo != "" || !stringSlicesEqual(u.SearchTokens, tokens) {
				write.Tokens = &tokens
			}
		}
		if write.Tokens != nil || write.Create != nil || write.Remove != nil || write.Refresh != nil {
			plan.Users = append(plan.Users, write)
		}
	}

	for id, target := range remap {
		if id == target {
			delete(remap, id)
		}
	}
	return plan, prevVersion, nil
}

func (s *service) commitOrgWrite(ctx context.Context, plan *OrgWritePlan) (int64, bool, int, map[string]string, error) {
	if s.journal != nil {
		if err := s.journal.Save(ctx, plan); err != nil {
			return 0, false, 0, nil, err
		}
	}
	version, err := s.applyOrgWrite(ctx, plan)
	if err != nil {
		return 0, false, 0, nil, err
	}
	notified := s.publishOrgTreeUpdated(ctx, version)
	return version, notified, plan.updatedUsers(), plan.Remap, nil
}

func (s *service) publishOrgTreeUpdated(ctx context.Context, version int64) bool {
	if s.eventHub == nil {
		return false
	}
	return s.eventHub.PublishOrgTreeUpdated(ctx, version) == nil
}

func (s *service) resumeOrgWrite(ctx context.Context) (*OrgWritePlan, int64, error) {
	if s.journal == nil {
		return nil, 0, nil
	}
	p, err := s.journal.Pending(ctx)
	if err != nil || p == nil {
		return nil, 0, err
	}
	var (
		version    int64
		superseded bool
		dirtyIDs   []string
		dirtyAccts []string
	)
	if strictTx := s.strictTxRunner(); strictTx != nil {
		err = strictTx.TransactionStrict(ctx, func(txCtx context.Context) error {
			version = 0
			superseded = false
			dirtyIDs = nil
			dirtyAccts = nil
			v, aErr := s.applyOrgWrite(txCtx, p)
			if errors.Is(aErr, repo.ErrOrgWriteSuperseded) {
				// Return nil so deleting the superseded pending WAL entry commits cleanly.
				superseded = true
				return nil
			}
			if aErr != nil {
				return aErr
			}
			version = v
			for _, w := range p.Users {
				if w.Tokens != nil {
					dirtyIDs = append(dirtyIDs, w.UserID)
					dirtyAccts = append(dirtyAccts, w.Account)
				}
			}
			return nil
		})
	} else {
		version, err = s.applyOrgWrite(ctx, p)
		if errors.Is(err, repo.ErrOrgWriteSuperseded) {
			superseded = true
			err = nil
		}
	}
	if err != nil {
		return nil, 0, err
	}
	if superseded {
		logger.FromContext(ctx, s.logger).Warn("discarded superseded pending org write",
			zap.String("requestKey", p.RequestKey),
			zap.Int64("planVersion", p.Version),
		)
		return nil, 0, nil
	}
	if len(dirtyIDs) > 0 {
		if inv, ok := s.users.(repo.UserCacheInvalidator); ok {
			postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			inv.InvalidateUsers(postCtx, dirtyIDs, dirtyAccts)
			cancel()
		}
	}
	return p, version, nil
}

func (s *service) finishPendingOrgWrite(ctx context.Context) error {
	p, version, err := s.resumeOrgWrite(ctx)
	if err == nil && p != nil {
		_ = s.publishOrgTreeUpdated(ctx, version)
	}
	return err
}

func (s *service) withSettledOrgRead(ctx context.Context, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strictTx := s.strictTxRunner(); strictTx != nil {
		if s.journal != nil {
			pending, err := s.journal.Pending(ctx)
			if err != nil {
				return err
			}
			if pending != nil {
				if err := s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
					return s.finishPendingOrgWrite(lockCtx)
				}); err != nil {
					return err
				}
			}
		}
		return strictTx.ReadSnapshot(ctx, fn)
	}
	s.orgMu.RLock()
	if s.journal != nil {
		pending, err := s.journal.Pending(ctx)
		if err != nil {
			s.orgMu.RUnlock()
			return err
		}
		if pending != nil {
			s.orgMu.RUnlock()
			if err := s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
				return s.finishPendingOrgWrite(lockCtx)
			}); err != nil {
				return err
			}
			s.orgMu.RLock()
		}
	}
	defer s.orgMu.RUnlock()
	return fn(ctx)
}

func (s *service) applyOrgWrite(ctx context.Context, p *OrgWritePlan) (int64, error) {
	_, currentVersion, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return 0, err
	}
	if currentVersion > p.Version {
		if s.journal != nil {
			if finishErr := s.journal.Finish(ctx, p.RequestKey); finishErr != nil {
				return 0, finishErr
			}
		}
		return 0, repo.ErrOrgWriteSuperseded
	}
	// Department rows can already carry the planned version while membership
	// replacement is incomplete. At equality the preceding user/settings
	// writes are done, but only ReplaceOrgSnapshot can verify the commit marker.
	if currentVersion < p.Version {
		for _, w := range p.Users {
			if err := s.applyOrgUser(ctx, w); err != nil {
				return 0, fmt.Errorf("apply organization user write: %w", err)
			}
		}
		if err := s.saveOrgSettings(ctx, ApplyOrgSnapshotReq{
			MemberVisibility:              p.Visibility,
			CrossDepartmentProfileDetails: p.WorkDetails,
			OrgTreeMemberCounts:           p.TreeCounts,
		}); err != nil {
			return 0, err
		}
	}
	version := currentVersion
	if p.Replace {
		version, err = s.contacts.ReplaceOrgSnapshot(ctx, p.Departments, p.Members, p.Version)
	} else if currentVersion < p.Version {
		_, version, err = s.contacts.ListDepartments(ctx)
		if err == nil && version < p.Version {
			version, err = s.contacts.BumpOrgTreeVersion(ctx, p.Version)
		}
	}
	if err != nil {
		if errors.Is(err, repo.ErrOrgWriteSuperseded) && s.journal != nil {
			_ = s.journal.Finish(ctx, p.RequestKey)
		}
		return 0, err
	}
	if s.journal != nil {
		return version, s.journal.Finish(ctx, p.RequestKey)
	}
	return version, nil
}

func (s *service) applyOrgUser(ctx context.Context, w OrgUserWrite) error {
	if w.Create != nil {
		if err := s.contacts.CreateEmployeeRecord(ctx, w.Create); err != nil {
			return err
		}
	}
	if r := w.Remove; r != nil {
		if _, err := s.contacts.MarkEmployeeRecordRemoved(ctx, r.UserID, r.RemovedAt, r.RemovedReason, r.RemovedByUserID, r.RemovedByAccount, r.DeptNames); err != nil {
			return err
		}
	}
	if r := w.Refresh; r != nil {
		if err := s.contacts.UpdateActiveEmployeeRecord(ctx, w.UserID, w.Nickname, r.Title, r.Departments); err != nil {
			return err
		}
	}
	if w.Tokens == nil {
		return nil
	}
	if s.users == nil {
		return errs.ErrInternalServer.WrapMsg("user storage unavailable")
	}
	fields := map[string]any{"search_tokens": *w.Tokens}
	if w.EmployeeNo != "" {
		fields["employee_no"] = w.EmployeeNo
	}
	if w.Title != nil {
		fields["job_title"] = *w.Title
	}
	if w.Departments != nil {
		fields["primary_dept_ids"] = *w.Departments
	}
	return s.users.UpdateProfile(ctx, w.UserID, w.Account, fields)
}

func (s *service) saveOrgSettings(ctx context.Context, req ApplyOrgSnapshotReq) error {
	if req.MemberVisibility != nil {
		visibility := strings.TrimSpace(*req.MemberVisibility)
		if visibility != model.OrgMemberVisibilityAll && visibility != model.OrgMemberVisibilityOwnDept {
			return errs.ErrArgs.WrapMsg("memberVisibility must be 'all' or 'own_dept'")
		}
		if err := s.contacts.SetOrgMemberVisibility(ctx, visibility); err != nil {
			return err
		}
	}
	if req.CrossDepartmentProfileDetails != nil {
		if err := s.contacts.SetCrossDepartmentProfileDetails(ctx, *req.CrossDepartmentProfileDetails); err != nil {
			return err
		}
	}
	if req.OrgTreeMemberCounts != nil {
		return s.contacts.SetOrgTreeMemberCounts(ctx, *req.OrgTreeMemberCounts)
	}
	return nil
}

func orgDepartmentRenamed(depts []string, previous, next map[string]string) bool {
	for _, id := range depts {
		if previous[id] != next[id] {
			return true
		}
	}
	return false
}

func orgStructureChanged(previous, next []*model.OrgDepartment, before, after []*model.UserDepartmentMember) bool {
	if len(previous) != len(next) || len(before) != len(after) {
		return true
	}
	deptByID := make(map[string]*model.OrgDepartment, len(previous))
	for _, dept := range previous {
		deptByID[dept.DeptID] = dept
	}
	for _, dept := range next {
		old := deptByID[dept.DeptID]
		if old == nil || old.Name != dept.Name || old.DeptCode != dept.DeptCode || old.ParentID != dept.ParentID ||
			old.SortOrder != dept.SortOrder || old.MemberVisibility != dept.MemberVisibility || old.AncestorPath != dept.AncestorPath {
			return true
		}
	}
	type memberKey struct{ dept, user string }
	members := make(map[memberKey]*model.UserDepartmentMember, len(before))
	for _, member := range before {
		members[memberKey{member.DeptID, member.UserID}] = member
	}
	for _, member := range after {
		old := members[memberKey{member.DeptID, member.UserID}]
		if old == nil || old.IsLeader != member.IsLeader || old.SortOrder != member.SortOrder {
			return true
		}
	}
	return false
}

func (s *service) loadChangedOrgUsers(
	ctx context.Context,
	previous, next map[string][]string,
	previousNames, nextNames map[string]string,
	updates []AdminUserUpdateInput,
) ([]*model.User, map[string]bool, error) {
	affected := make(map[string]bool)
	required := make(map[string]bool)
	for uid, old := range previous {
		sort.Strings(old)
		if !stringSlicesEqual(old, next[uid]) || orgDepartmentRenamed(next[uid], previousNames, nextNames) {
			affected[uid] = true
		}
	}
	for uid, depts := range next {
		for _, id := range depts {
			if _, found := slices.BinarySearch(previous[uid], id); !found {
				affected[uid] = true
				required[uid] = true
			}
		}
	}
	for _, update := range updates {
		if uid := strings.TrimSpace(update.UserID); uid != "" {
			affected[uid] = true
			required[uid] = true
		}
	}
	ids := make([]string, 0, len(affected))
	for uid := range affected {
		ids = append(ids, uid)
	}
	// Keep employee-number allocation stable when several users join in one request.
	sort.Strings(ids)
	users, err := s.findOrgUsersByID(ctx, ids)
	if err != nil {
		return nil, nil, err
	}
	sort.Slice(users, func(i, j int) bool {
		if users[i].Account == users[j].Account {
			return users[i].UserID < users[j].UserID
		}
		return users[i].Account < users[j].Account
	})
	return users, required, nil
}

func (s *service) findOrgUsersByID(ctx context.Context, ids []string) ([]*model.User, error) {
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user storage unavailable")
	}
	users := make([]*model.User, 0, len(ids))
	for start := 0; start < len(ids); start += 1000 {
		batch, err := s.users.FindByUserIDs(ctx, ids[start:min(start+1000, len(ids))])
		if err != nil {
			return nil, err
		}
		users = append(users, batch...)
	}
	return users, nil
}
