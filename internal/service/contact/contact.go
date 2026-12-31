// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contact

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func (s *service) deptNameMap(ctx context.Context) map[string]string {
	depts, _, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil
	}
	m := make(map[string]string, len(depts))
	for _, d := range depts {
		m[d.DeptID] = d.Name
	}
	return m
}

func toUserProfileDTO(u *model.User, deptNames map[string]string) dto.UserProfileDTO {
	if u == nil {
		return dto.UserProfileDTO{}
	}
	names := make([]string, 0, len(u.PrimaryDeptIDs))
	for _, id := range u.PrimaryDeptIDs {
		if name, ok := deptNames[id]; ok && name != "" {
			names = append(names, name)
		}
	}
	return dto.UserProfileDTO{
		UserID:          u.UserID,
		Account:         u.Account,
		Nickname:        u.Nickname,
		EmployeeNo:      u.EmployeeNo,
		Email:           u.Email,
		Phone:           u.Phone,
		JobTitle:        u.JobTitle,
		Signature:       u.Signature,
		AvatarURL:       urlguard.SanitizeAvatarURL(u.AvatarURL),
		PrimaryDeptIDs:  append([]string(nil), u.PrimaryDeptIDs...),
		DepartmentNames: names,
		InOrgDirectory:  len(u.PrimaryDeptIDs) > 0,
		Status:          u.Status,
		UpdatedAtMs:     u.UpdatedAt,
	}
}

func directoryIdentity(u *model.User) dto.UserProfileDTO {
	return dto.UserProfileDTO{
		UserID:    u.UserID,
		Account:   u.Account,
		Nickname:  u.Nickname,
		AvatarURL: urlguard.SanitizeAvatarURL(u.AvatarURL),
	}
}

// A profile view belongs to the recipient of the DTO, including pushed events.
type profileView struct {
	viewer                       string
	names                        map[string]string
	own                          map[string]struct{}
	hasOrg, restricted, showWork bool
}

func (s *service) profileView(ctx context.Context, viewer string) (profileView, error) {
	v := profileView{viewer: strings.TrimSpace(viewer), names: map[string]string{}}
	depts, _, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return v, err
	}
	for _, d := range depts {
		v.names[d.DeptID] = d.Name
	}
	hasOrg, all, own, err := s.resolveUserOrgVisibility(ctx, v.viewer, depts)
	if err != nil {
		return v, err
	}
	v.own = own
	v.hasOrg = hasOrg
	v.restricted = v.viewer != "" && (!hasOrg || !all)
	if v.viewer == "" || hasOrg {
		v.showWork, err = s.contacts.GetCrossDepartmentProfileDetails(ctx)
		return v, err
	}
	return v, nil
}

func acceptedRelation(r *model.ContactRelation) bool {
	return r != nil && (r.SourceType == model.ContactSourcePersonalAdd || r.SourceType == model.ContactSourceOrgColleague)
}

func (v profileView) project(u *model.User, accepted, discovery, shared bool) dto.UserProfileDTO {
	p := toUserProfileDTO(u, v.names)
	if u == nil || u.UserID == v.viewer || v.viewer == "" {
		return p
	}
	if !v.hasOrg {
		if !accepted {
			return directoryIdentity(u)
		}
		p.EmployeeNo, p.JobTitle = "", ""
		p.PrimaryDeptIDs, p.DepartmentNames = nil, nil
		p.InOrgDirectory = false
		return p
	}
	targetInOrg := shared || len(u.PrimaryDeptIDs) > 0
	if !targetInOrg && !accepted {
		return directoryIdentity(u)
	}
	if v.restricted && !accepted {
		if shared {
			return orgScopedProfile(u, v.names, v.own)
		}
		limited := directoryIdentity(u)
		if v.showWork && !discovery {
			limited.EmployeeNo, limited.JobTitle = p.EmployeeNo, p.JobTitle
			limited.PrimaryDeptIDs, limited.DepartmentNames = p.PrimaryDeptIDs, p.DepartmentNames
		}
		return limited
	}
	if !shared && !v.showWork {
		p.EmployeeNo, p.JobTitle = "", ""
		p.PrimaryDeptIDs, p.DepartmentNames = nil, nil
	}
	return p
}

// Use authoritative member links for the shared-department exception. A profile
// can lag a directory update, so primary_dept_ids alone must not grant access.
func (v profileView) needsSharedCheck(accepted bool) bool {
	return len(v.own) > 0 && ((v.restricted && !accepted) || !v.showWork)
}

func (v profileView) projectWithDepts(u *model.User, links []*model.UserDepartmentMember, accepted, discovery bool) dto.UserProfileDTO {
	shared := false
	if u != nil && u.UserID != v.viewer && v.needsSharedCheck(accepted) {
		for _, link := range links {
			if _, ok := v.own[link.DeptID]; ok {
				shared = true
				break
			}
		}
	}
	return v.project(u, accepted, discovery, shared)
}

func (s *service) preloadUserDepts(ctx context.Context, v profileView, userIDs []string) (map[string][]*model.UserDepartmentMember, error) {
	if len(userIDs) == 0 || len(v.own) == 0 {
		return nil, nil
	}
	dedup := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, id := range userIDs {
		if id == "" || id == v.viewer {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		dedup = append(dedup, id)
	}
	if len(dedup) == 0 {
		return nil, nil
	}
	return s.contacts.ListUsersDepartments(ctx, dedup)
}

func (s *service) visibleProfile(ctx context.Context, v profileView, u *model.User, accepted, discovery bool) (dto.UserProfileDTO, error) {
	if u != nil && u.UserID != v.viewer && v.needsSharedCheck(accepted) {
		links, err := s.contacts.ListUserDepartments(ctx, u.UserID)
		if err != nil {
			return dto.UserProfileDTO{}, err
		}
		return v.projectWithDepts(u, links, accepted, discovery), nil
	}
	return v.project(u, accepted, discovery, false), nil
}

func toRelationDTO(rel *model.ContactRelation, profile *dto.UserProfileDTO) dto.ContactRelationDTO {
	if rel == nil {
		return dto.ContactRelationDTO{}
	}
	return dto.ContactRelationDTO{
		OwnerUserID:  rel.OwnerUserID,
		TargetUserID: rel.TargetUserID,
		Remark:       rel.Remark,
		IsFavorite:   rel.IsFavorite,
		IsIntimate:   rel.IsIntimate,
		IsBlocked:    rel.IsBlocked,
		GroupIDs:     append([]string(nil), rel.GroupIDs...),
		SourceType:   rel.SourceType,
		CreatedAtMs:  rel.CreatedAt,
		UpdatedAtMs:  rel.UpdatedAt,
		Profile:      profile,
	}
}

func (s *service) GetUserProfile(ctx context.Context, req *dto.GetUserProfileReq) (*dto.GetUserProfileResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	targetID := strings.TrimSpace(req.TargetUserID)
	if targetID == "" {
		targetID = strings.TrimSpace(req.OperatorUserID)
	}
	if targetID == "" {
		return nil, errs.ErrArgs.WrapMsg("targetUserID is required")
	}
	resp := &dto.GetUserProfileResp{}
	err := s.withOrgReadSnapshot(ctx, func(readCtx context.Context) error {
		users, err := s.users.FindByUserIDs(readCtx, []string{targetID})
		if err != nil {
			return err
		}
		if len(users) == 0 || users[0] == nil {
			return errs.ErrUserIDNotFound.WrapMsg("user not found")
		}
		operatorID := strings.TrimSpace(req.OperatorUserID)
		if operatorID == "" || operatorID == targetID {
			resp.Profile = toUserProfileDTO(users[0], s.deptNameMap(readCtx))
		}
		if operatorID != "" && operatorID == targetID {
			// Only the user themselves can inspect their own historical employee numbers and org removal reasons.
			if recs, err := s.contacts.ListUserEmployeeRecords(readCtx, targetID); err == nil && len(recs) > 0 {
				history := make([]dto.OrgEmployeeRecordDTO, 0, len(recs))
				for _, rec := range recs {
					history = append(history, dto.OrgEmployeeRecordDTO{
						RecordID:      rec.RecordID,
						OrgCode:       rec.OrgCode,
						EmployeeNo:    rec.EmployeeNo,
						JobTitle:      rec.JobTitle,
						DeptNames:     append([]string(nil), rec.DeptNames...),
						Status:        rec.Status,
						JoinedAtMs:    rec.JoinedAt,
						RemovedAtMs:   rec.RemovedAt,
						RemovedReason: rec.RemovedReason,
					})
				}
				resp.OrgHistory = history
			}
		} else if operatorID != "" && operatorID != targetID {
			rel, err := s.contacts.GetRelation(readCtx, operatorID, targetID)
			if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
				return err
			}
			if rel != nil {
				relDTO := toRelationDTO(rel, nil)
				resp.Relation = &relDTO
			}
			isAccepted := acceptedRelation(rel) && (rel == nil || !rel.IsBlocked)
			if isAccepted {
				blockedByTarget, err := s.contacts.IsBlocked(readCtx, targetID, operatorID)
				if err != nil {
					return err
				}
				isAccepted = !blockedByTarget
			}
			view, err := s.profileView(readCtx, operatorID)
			if err != nil {
				return err
			}
			resp.Profile, err = s.visibleProfile(readCtx, view, users[0], isAccepted, false)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) UpdateUserProfile(ctx context.Context, req *dto.UpdateUserProfileReq) (*dto.UpdateUserProfileResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	userID := strings.TrimSpace(req.UserID)
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	users, err := s.users.FindByUserIDs(ctx, []string{userID})
	if err != nil {
		return nil, err
	}
	if len(users) == 0 || users[0] == nil {
		return nil, errs.ErrUserIDNotFound.WrapMsg("user not found")
	}
	u := users[0]
	update := make(map[string]any)
	if req.Nickname != nil {
		nick := strings.TrimSpace(*req.Nickname)
		if nick == "" || len([]rune(nick)) > 64 {
			return nil, errs.ErrArgs.WrapMsg("nickname must be 1..64 characters")
		}
		u.Nickname = nick
		update["nickname"] = nick
	}
	if req.Signature != nil {
		sig := strings.TrimSpace(*req.Signature)
		if len([]rune(sig)) > 128 {
			sig = string([]rune(sig)[:128])
		}
		u.Signature = sig
		update["signature"] = sig
	}
	if req.Email != nil {
		email := strings.TrimSpace(*req.Email)
		if len([]rune(email)) > 128 {
			return nil, errs.ErrArgs.WrapMsg("email must be at most 128 characters")
		}
		u.Email = email
		update["email"] = email
	}
	if req.Phone != nil {
		phone := strings.TrimSpace(*req.Phone)
		if len([]rune(phone)) > 32 {
			return nil, errs.ErrArgs.WrapMsg("phone must be at most 32 characters")
		}
		u.Phone = phone
		update["phone"] = phone
	}
	if req.AvatarURL != nil {
		avatar := strings.TrimSpace(*req.AvatarURL)
		if avatar != "" {
			if err := urlguard.ValidateAvatarURL(avatar); err != nil {
				return nil, errs.ErrArgs.WrapMsg(err.Error())
			}
		}
		u.AvatarURL = avatar
		update["avatar_url"] = avatar
	}
	deptNames := s.deptNameMap(ctx)
	if len(update) > 0 {
		var extraDeptNames []string
		for _, id := range u.PrimaryDeptIDs {
			if name := deptNames[id]; name != "" {
				extraDeptNames = append(extraDeptNames, name)
			}
		}
		u.SearchTokens = model.BuildSearchTokens(u, extraDeptNames...)
		update["search_tokens"] = u.SearchTokens
		if err := s.users.UpdateProfile(ctx, u.UserID, u.Account, update); err != nil {
			return nil, err
		}
		if req.Nickname != nil && len(u.PrimaryDeptIDs) > 0 {
			_ = s.contacts.UpdateActiveEmployeeRecord(ctx, u.UserID, u.Nickname, u.JobTitle, extraDeptNames)
		}
	}
	return &dto.UpdateUserProfileResp{
		Profile: toUserProfileDTO(u, deptNames),
	}, nil
}

func (s *service) acceptedAndUnblockedSet(ctx context.Context, viewerID string, rels []*model.ContactRelation) (map[string]bool, error) {
	out := make(map[string]bool)
	viewer := strings.TrimSpace(viewerID)
	candidates := make([]string, 0, len(rels))
	seen := make(map[string]struct{}, len(rels))
	for _, r := range rels {
		if r == nil || r.IsBlocked || !acceptedRelation(r) {
			continue
		}
		tid := strings.TrimSpace(r.TargetUserID)
		if tid == "" {
			continue
		}
		if viewer == "" || viewer == tid || s.contacts == nil {
			out[tid] = true
			continue
		}
		if _, dup := seen[tid]; dup {
			continue
		}
		seen[tid] = struct{}{}
		candidates = append(candidates, tid)
	}
	if len(candidates) == 0 {
		return out, nil
	}
	blocking, err := s.contacts.FindUsersBlockingViewer(ctx, candidates, viewer)
	if err != nil {
		return nil, err
	}
	for _, tid := range candidates {
		if !blocking[tid] {
			out[tid] = true
		}
	}
	return out, nil
}

func (s *service) SearchDirectory(ctx context.Context, req *dto.SearchDirectoryReq) (*dto.SearchDirectoryResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	keyword := strings.TrimSpace(req.Keyword)
	scope := strings.ToLower(strings.TrimSpace(req.Scope))
	if scope == "" {
		scope = "all"
	}
	if scope != "all" && scope != "org" && scope != "contacts" && scope != "exact" {
		return nil, errs.ErrArgs.WrapMsg("invalid directory scope")
	}
	var resp *dto.SearchDirectoryResp
	err := s.withOrgReadSnapshot(ctx, func(readCtx context.Context) error {
		var sErr error
		resp, sErr = s.searchDirectoryInSnapshot(readCtx, req, keyword, scope)
		return sErr
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) searchDirectoryInSnapshot(ctx context.Context, req *dto.SearchDirectoryReq, keyword, scope string) (*dto.SearchDirectoryResp, error) {
	view, err := s.profileView(ctx, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	restricted, ownDeptSet := view.restricted, view.own
	acceptedSet := map[string]struct{}{}
	profile := func(u *model.User) (dto.UserProfileDTO, error) {
		_, isAccepted := acceptedSet[u.UserID]
		return s.visibleProfile(ctx, view, u, isAccepted, true)
	}

	// Exact account / employeeNo / email lookup allows discovering external accounts to send contact requests.
	if scope == "exact" {
		if keyword == "" {
			return &dto.SearchDirectoryResp{Users: []dto.UserProfileDTO{}}, nil
		}
		u, err := s.users.TakeByExactIdentifier(ctx, keyword)
		if err != nil {
			if errs.IsCode(err, errs.RecordNotFoundError) {
				return &dto.SearchDirectoryResp{Users: []dto.UserProfileDTO{}}, nil
			}
			return nil, err
		}
		if u.UserID != view.viewer && view.viewer != "" {
			rel, err := s.contacts.GetRelation(ctx, view.viewer, u.UserID)
			if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
				return nil, err
			}
			if acceptedRelation(rel) && !rel.IsBlocked {
				blockedByTarget, err := s.contacts.IsBlocked(ctx, u.UserID, view.viewer)
				if err != nil {
					return nil, err
				}
				if !blockedByTarget {
					acceptedSet[u.UserID] = struct{}{}
				}
			}
		}
		match, err := profile(u)
		if err != nil {
			return nil, err
		}
		return &dto.SearchDirectoryResp{
			Total: 1,
			Users: []dto.UserProfileDTO{match},
		}, nil
	}

	var restrictIDs []string
	reqDept := strings.TrimSpace(req.DeptID)
	if scope == "contacts" {
		rels, err := s.contacts.ListRelations(ctx, req.OperatorUserID, 0)
		if err != nil {
			return nil, err
		}
		unblocked, bErr := s.acceptedAndUnblockedSet(ctx, view.viewer, rels)
		if bErr != nil {
			return nil, bErr
		}
		restrictIDs = make([]string, 0, len(rels))
		for _, r := range rels {
			if r != nil && !r.IsBlocked && acceptedRelation(r) {
				restrictIDs = append(restrictIDs, r.TargetUserID)
				if unblocked[r.TargetUserID] {
					acceptedSet[r.TargetUserID] = struct{}{}
				}
			}
		}
	} else if scope == "org" && view.viewer != "" && !view.hasOrg {
		return &dto.SearchDirectoryResp{Users: []dto.UserProfileDTO{}}, nil
	} else if restricted {
		if reqDept != "" {
			if _, ok := ownDeptSet[reqDept]; !ok {
				return &dto.SearchDirectoryResp{Users: []dto.UserProfileDTO{}}, nil
			}
		}
		allowedSet := map[string]struct{}{view.viewer: {}}
		for ownDeptID := range ownDeptSet {
			for offset := int64(0); ; {
				members, total, err := s.contacts.ListDepartmentMembers(ctx, ownDeptID, offset, 200)
				if err != nil {
					return nil, err
				}
				for _, member := range members {
					allowedSet[member.UserID] = struct{}{}
				}
				offset += int64(len(members))
				if offset >= total || len(members) == 0 {
					break
				}
			}
		}
		if scope == "all" && reqDept == "" && view.viewer != "" {
			rels, err := s.contacts.ListRelations(ctx, view.viewer, 0)
			if err != nil {
				return nil, err
			}
			unblocked, bErr := s.acceptedAndUnblockedSet(ctx, view.viewer, rels)
			if bErr != nil {
				return nil, bErr
			}
			for id := range unblocked {
				acceptedSet[id] = struct{}{}
				allowedSet[id] = struct{}{}
			}
		}
		restrictIDs = make([]string, 0, len(allowedSet))
		for id := range allowedSet {
			restrictIDs = append(restrictIDs, id)
		}
	} else if view.viewer != "" {
		if scope == "all" {
			rels, err := s.contacts.ListRelations(ctx, view.viewer, 0)
			if err != nil {
				return nil, err
			}
			unblocked, bErr := s.acceptedAndUnblockedSet(ctx, view.viewer, rels)
			if bErr != nil {
				return nil, bErr
			}
			for id := range unblocked {
				acceptedSet[id] = struct{}{}
			}
		}
		if reqDept == "" {
			allowedSet := make(map[string]struct{})
			if scope == "all" {
				allowedSet[view.viewer] = struct{}{}
				for id := range acceptedSet {
					allowedSet[id] = struct{}{}
				}
			}
			allMembers, err := s.contacts.ListAllDepartmentMembers(ctx)
			if err != nil {
				return nil, err
			}
			for _, member := range allMembers {
				if member == nil || strings.TrimSpace(member.UserID) == "" {
					continue
				}
				if _, validDept := view.names[member.DeptID]; validDept {
					allowedSet[member.UserID] = struct{}{}
				}
			}
			if len(allowedSet) == 0 {
				return &dto.SearchDirectoryResp{Users: []dto.UserProfileDTO{}}, nil
			}
			restrictIDs = make([]string, 0, len(allowedSet))
			for id := range allowedSet {
				restrictIDs = append(restrictIDs, id)
			}
		}
	}

	users, total, err := s.users.SearchByPrefix(ctx, keyword, strings.TrimSpace(req.DeptID), restrictIDs, req.Offset, req.Limit)
	if err != nil {
		return nil, err
	}
	needDeptIDs := make([]string, 0, len(users))
	for _, u := range users {
		_, isAccepted := acceptedSet[u.UserID]
		if view.needsSharedCheck(isAccepted) {
			needDeptIDs = append(needDeptIDs, u.UserID)
		}
	}
	deptMap, err := s.preloadUserDepts(ctx, view, needDeptIDs)
	if err != nil {
		return nil, err
	}
	out := make([]dto.UserProfileDTO, 0, len(users))
	seen := make(map[string]struct{}, len(users))
	for _, u := range users {
		seen[u.UserID] = struct{}{}
		_, isAccepted := acceptedSet[u.UserID]
		out = append(out, view.projectWithDepts(u, deptMap[u.UserID], isAccepted, true))
	}
	// If scope=="all" and keyword looks like an exact identifier not yet matched, append exact lookup.
	if scope == "all" && keyword != "" && req.DeptID == "" && req.Offset == 0 {
		if exact, err := s.users.TakeByExactIdentifier(ctx, keyword); err == nil && exact != nil {
			if _, ok := seen[exact.UserID]; !ok {
				// acceptedSet already excluded users who blocked view.viewer via FindUsersBlockingViewer.
				match, err := profile(exact)
				if err != nil {
					return nil, err
				}
				out = append(out, match)
				total++
			}
		}
	}
	return &dto.SearchDirectoryResp{
		Total: total,
		Users: out,
	}, nil
}

func orgScopedProfile(u *model.User, deptNames map[string]string, ownDeptSet map[string]struct{}) dto.UserProfileDTO {
	profile := *u
	profile.PrimaryDeptIDs = nil
	for _, id := range u.PrimaryDeptIDs {
		if _, ok := ownDeptSet[id]; ok {
			profile.PrimaryDeptIDs = append(profile.PrimaryDeptIDs, id)
		}
	}
	return toUserProfileDTO(&profile, deptNames)
}

func (s *service) resolveUserOrgVisibility(
	ctx context.Context,
	userID string,
	depts []*model.OrgDepartment,
) (hasOrg bool, canViewAll bool, ownDeptSet map[string]struct{}, err error) {
	userID = strings.TrimSpace(userID)
	if userID == "" || len(depts) == 0 {
		return false, false, nil, nil
	}
	members, err := s.contacts.ListUserDepartments(ctx, userID)
	if err != nil {
		return false, false, nil, err
	}
	if len(members) == 0 {
		return false, false, nil, nil
	}
	orgDefault, err := s.contacts.GetOrgMemberVisibility(ctx)
	if err != nil {
		return false, false, nil, err
	}
	orgDefault = model.NormalizeOrgMemberVisibility(orgDefault)

	deptByID := make(map[string]*model.OrgDepartment, len(depts))
	for _, d := range depts {
		deptByID[d.DeptID] = d
	}
	ownDeptSet = make(map[string]struct{}, len(members))
	returnRestricted := false
	for _, m := range members {
		d, ok := deptByID[m.DeptID]
		if !ok {
			continue
		}
		ownDeptSet[d.DeptID] = struct{}{}
		visibility := orgDefault
		for current, remaining := d, len(deptByID); current != nil && remaining > 0; remaining-- {
			if override := model.NormalizeDeptMemberVisibility(current.MemberVisibility); override != model.OrgMemberVisibilityInherit {
				visibility = override
				break
			}
			current = deptByID[current.ParentID]
		}
		if visibility == model.OrgMemberVisibilityOwnDept {
			returnRestricted = true
		}
	}
	return len(ownDeptSet) > 0, !returnRestricted && len(ownDeptSet) > 0, ownDeptSet, nil
}

func (s *service) GetOrgTree(ctx context.Context, req *dto.GetOrgTreeReq) (*dto.GetOrgTreeResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	var resp *dto.GetOrgTreeResp
	err := s.withOrgReadSnapshot(ctx, func(readCtx context.Context) error {
		var tErr error
		resp, tErr = s.getOrgTreeInSnapshot(readCtx, req)
		return tErr
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) getOrgTreeInSnapshot(ctx context.Context, req *dto.GetOrgTreeReq) (*dto.GetOrgTreeResp, error) {
	depts, version, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	if len(depts) == 0 {
		return &dto.GetOrgTreeResp{
			TreeVersion:      version,
			NotModified:      false,
			MemberVisibility: model.OrgMemberVisibilityAll,
			Departments:      []dto.OrgDepartmentDTO{},
		}, nil
	}
	effectiveVisibility := model.OrgMemberVisibilityAll
	var visibleDeptIDs, countableDeptIDs map[string]struct{}
	if strings.TrimSpace(req.OperatorUserID) != "" {
		hasOrg, canViewAll, ownDeptSet, err := s.resolveUserOrgVisibility(ctx, req.OperatorUserID, depts)
		if err != nil {
			return nil, err
		}
		if !hasOrg {
			return &dto.GetOrgTreeResp{
				TreeVersion: version,
				NotModified: false,
				Departments: []dto.OrgDepartmentDTO{},
			}, nil
		}
		if !canViewAll {
			effectiveVisibility = model.OrgMemberVisibilityOwnDept
			countableDeptIDs = ownDeptSet
			parents := make(map[string]string, len(depts))
			for _, dept := range depts {
				parents[dept.DeptID] = dept.ParentID
			}
			visibleDeptIDs = make(map[string]struct{})
			for id := range ownDeptSet {
				for current := id; current != ""; current = parents[current] {
					if _, seen := visibleDeptIDs[current]; seen {
						break
					}
					visibleDeptIDs[current] = struct{}{}
				}
			}
		}
	}
	// Restricted responses must replace cached full trees even if the version is unchanged.
	if visibleDeptIDs == nil && req.ClientVersion > 0 && req.ClientVersion == version {
		return &dto.GetOrgTreeResp{
			TreeVersion:      version,
			NotModified:      true,
			MemberVisibility: effectiveVisibility,
			Departments:      []dto.OrgDepartmentDTO{},
		}, nil
	}
	out := make([]dto.OrgDepartmentDTO, 0, len(depts))
	for _, d := range depts {
		if visibleDeptIDs != nil {
			if _, visible := visibleDeptIDs[d.DeptID]; !visible {
				continue
			}
		}
		out = append(out, dto.OrgDepartmentDTO{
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
	showMemberCounts, err := s.contacts.GetOrgTreeMemberCounts(ctx)
	if err != nil {
		return nil, err
	}
	if showMemberCounts {
		members, err := s.contacts.ListAllDepartmentMembers(ctx)
		if err != nil {
			return nil, err
		}
		setDescendantMemberCounts(out, members, countableDeptIDs)
	}
	return &dto.GetOrgTreeResp{
		TreeVersion:      version,
		NotModified:      false,
		MemberVisibility: effectiveVisibility,
		Departments:      out,
	}, nil
}

// Count unique users in visible descendants only. An ancestor may be visible
// for navigation while its own membership remains restricted.
func setDescendantMemberCounts(depts []dto.OrgDepartmentDTO, members []*model.UserDepartmentMember, countableDeptIDs map[string]struct{}) {
	parents := make(map[string]string, len(depts))
	usersByAncestor := make(map[string]map[string]struct{})
	for _, dept := range depts {
		parents[dept.DeptID] = dept.ParentID
	}
	for _, dept := range depts {
		if _, exists := parents[dept.ParentID]; exists {
			usersByAncestor[dept.ParentID] = make(map[string]struct{})
		}
	}
	for _, member := range members {
		if countableDeptIDs != nil {
			if _, allowed := countableDeptIDs[member.DeptID]; !allowed {
				continue
			}
		}
		for ancestor, remaining := parents[member.DeptID], len(parents); ancestor != "" && remaining > 0; remaining-- {
			if users := usersByAncestor[ancestor]; users != nil && member.UserID != "" {
				users[member.UserID] = struct{}{}
			}
			ancestor = parents[ancestor]
		}
	}
	for i := range depts {
		if users, hasChildren := usersByAncestor[depts[i].DeptID]; hasChildren || depts[i].ParentID == "" {
			count := len(users)
			depts[i].DescendantMemberCount = &count
		}
	}
}

func (s *service) GetDeptMembers(ctx context.Context, req *dto.GetDeptMembersReq) (*dto.GetDeptMembersResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	deptID := strings.TrimSpace(req.DeptID)
	if deptID == "" {
		return nil, errs.ErrArgs.WrapMsg("deptID is required")
	}
	var resp *dto.GetDeptMembersResp
	err := s.withOrgReadSnapshot(ctx, func(readCtx context.Context) error {
		var dErr error
		resp, dErr = s.getDeptMembersInSnapshot(readCtx, req, deptID)
		return dErr
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) getDeptMembersInSnapshot(ctx context.Context, req *dto.GetDeptMembersReq, deptID string) (*dto.GetDeptMembersResp, error) {
	view, err := s.profileView(ctx, req.OperatorUserID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.OperatorUserID) != "" {
		if len(view.own) == 0 {
			return &dto.GetDeptMembersResp{
				DeptID:  deptID,
				Total:   0,
				Members: []dto.DeptMemberDTO{},
			}, nil
		}
		if view.restricted {
			if _, ok := view.own[deptID]; !ok {
				return &dto.GetDeptMembersResp{
					DeptID:     deptID,
					Total:      0,
					Members:    []dto.DeptMemberDTO{},
					Restricted: true,
				}, nil
			}
		}
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	members, total, err := s.contacts.ListDepartmentMembers(ctx, deptID, req.Offset, req.Limit)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(members))
	for _, m := range members {
		ids = append(ids, m.UserID)
	}
	users, err := s.users.FindByUserIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	userMap := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userMap[u.UserID] = u
		}
	}
	_, shared := view.own[deptID]
	var deptMap map[string][]*model.UserDepartmentMember
	if !shared && !view.showWork && len(view.own) > 0 {
		// Colleagues listed in another department may also share one with the viewer.
		deptMap, err = s.preloadUserDepts(ctx, view, ids)
		if err != nil {
			return nil, err
		}
	}
	out := make([]dto.DeptMemberDTO, 0, len(members))
	for _, m := range members {
		u := userMap[m.UserID]
		if u == nil || u.Status == model.UserStatusDisabled {
			continue
		}
		var profile dto.UserProfileDTO
		if !shared && !view.showWork && len(view.own) > 0 {
			profile = view.projectWithDepts(u, deptMap[u.UserID], false, true)
		} else {
			profile = view.project(u, false, true, shared)
		}
		out = append(out, dto.DeptMemberDTO{
			DeptID:    m.DeptID,
			IsLeader:  m.IsLeader,
			SortOrder: m.SortOrder,
			Profile:   profile,
		})
	}
	return &dto.GetDeptMembersResp{
		DeptID:  deptID,
		Total:   total,
		Members: out,
	}, nil
}

func (s *service) SyncContactSnapshot(ctx context.Context, req *dto.SyncContactSnapshotReq) (*dto.SyncContactSnapshotResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	userID := strings.TrimSpace(req.UserID)
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	rels, err := s.contacts.ListRelations(ctx, userID, req.UpdatedAfterMs)
	if err != nil {
		return nil, err
	}
	groups, err := s.contacts.ListGroups(ctx, userID)
	if err != nil {
		return nil, err
	}
	reqs, err := s.contacts.ListRequests(ctx, userID, 100)
	if err != nil {
		return nil, err
	}
	var pendingCount int64
	for _, r := range reqs {
		if r.ToUserID == userID && (r.Status == model.ContactRequestPending || r.Status == model.ContactRequestAccepting) {
			pendingCount++
		}
	}

	targetIDs := make([]string, 0, len(rels))
	for _, r := range rels {
		targetIDs = append(targetIDs, r.TargetUserID)
	}
	users, err := s.users.FindByUserIDs(ctx, targetIDs)
	if err != nil {
		return nil, err
	}
	userMap := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userMap[u.UserID] = u
		}
	}
	view, err := s.profileView(ctx, userID)
	if err != nil {
		return nil, err
	}
	acceptedByTarget, bErr := s.acceptedAndUnblockedSet(ctx, userID, rels)
	if bErr != nil {
		return nil, bErr
	}
	needDeptIDs := make([]string, 0, len(rels))
	for _, r := range rels {
		if u := userMap[r.TargetUserID]; u != nil && view.needsSharedCheck(acceptedByTarget[r.TargetUserID]) {
			needDeptIDs = append(needDeptIDs, u.UserID)
		}
	}
	deptMap, err := s.preloadUserDepts(ctx, view, needDeptIDs)
	if err != nil {
		return nil, err
	}
	contactDTOs := make([]dto.ContactRelationDTO, 0, len(rels))
	for _, r := range rels {
		var prof *dto.UserProfileDTO
		if u := userMap[r.TargetUserID]; u != nil {
			p := view.projectWithDepts(u, deptMap[u.UserID], acceptedByTarget[r.TargetUserID], false)
			prof = &p
		}
		contactDTOs = append(contactDTOs, toRelationDTO(r, prof))
	}
	groupDTOs := make([]dto.ContactGroupDTO, 0, len(groups))
	for _, g := range groups {
		groupDTOs = append(groupDTOs, dto.ContactGroupDTO{
			GroupID:     g.GroupID,
			Name:        g.Name,
			SortOrder:   g.SortOrder,
			UpdatedAtMs: g.UpdatedAt,
		})
	}
	return &dto.SyncContactSnapshotResp{
		ServerTimeMs: time.Now().UnixMilli(),
		Contacts:     contactDTOs,
		Groups:       groupDTOs,
		PendingCount: pendingCount,
	}, nil
}

func (s *service) UpsertContactRelation(ctx context.Context, req *dto.UpsertContactRelationReq) (*dto.UpsertContactRelationResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	ownerID := strings.TrimSpace(req.OwnerUserID)
	targetID := strings.TrimSpace(req.TargetUserID)
	if ownerID == "" || targetID == "" || ownerID == targetID {
		return nil, errs.ErrArgs.WrapMsg("invalid ownerUserID or targetUserID")
	}
	targetUsers, err := s.users.FindByUserIDs(ctx, []string{targetID})
	if err != nil {
		return nil, err
	}
	if len(targetUsers) == 0 || targetUsers[0] == nil {
		return nil, errs.ErrUserIDNotFound.WrapMsg("target user not found")
	}

	existing, err := s.contacts.GetRelation(ctx, ownerID, targetID)
	if err != nil && !errs.IsCode(err, errs.RecordNotFoundError) {
		return nil, err
	}
	rel := existing
	if rel == nil {
		if req.IsBlocked == nil || !*req.IsBlocked ||
			(req.IsFavorite != nil && *req.IsFavorite) ||
			(req.IsIntimate != nil && *req.IsIntimate) ||
			(req.Remark != nil && strings.TrimSpace(*req.Remark) != "") ||
			(req.HasGroupIDs && len(req.GroupIDs) > 0) {
			return nil, errs.ErrContactNotFound.WrapMsg("an accepted contact request is required")
		}
		rel = &model.ContactRelation{
			OwnerUserID:  ownerID,
			TargetUserID: targetID,
			SourceType:   model.ContactSourceBlockOnly,
			GroupIDs:     []string{},
		}
	} else if rel.SourceType == model.ContactSourceBlockOnly {
		if req.IsBlocked != nil && !*req.IsBlocked {
			_, err := s.RemoveContactRelation(ctx, &dto.RemoveContactRelationReq{OwnerUserID: ownerID, TargetUserID: targetID})
			return &dto.UpsertContactRelationResp{}, err
		}
		if req.IsBlocked == nil ||
			(req.IsFavorite != nil && *req.IsFavorite) ||
			(req.IsIntimate != nil && *req.IsIntimate) ||
			(req.Remark != nil && strings.TrimSpace(*req.Remark) != "") ||
			(req.HasGroupIDs && len(req.GroupIDs) > 0) {
			return nil, errs.ErrContactNotFound.WrapMsg("an accepted contact request is required")
		}
	}
	if req.Remark != nil {
		remark := strings.TrimSpace(*req.Remark)
		if len([]rune(remark)) > 64 {
			remark = string([]rune(remark)[:64])
		}
		rel.Remark = remark
	}
	if req.IsFavorite != nil {
		rel.IsFavorite = *req.IsFavorite
	}
	if req.IsIntimate != nil {
		rel.IsIntimate = *req.IsIntimate
	}
	if req.IsBlocked != nil {
		rel.IsBlocked = *req.IsBlocked
	}
	if req.HasGroupIDs {
		rel.GroupIDs = append([]string(nil), req.GroupIDs...)
	}
	view, err := s.profileView(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	isAccepted := acceptedRelation(rel) && !rel.IsBlocked
	if isAccepted {
		blockedByTarget, bErr := s.contacts.IsBlocked(ctx, targetID, ownerID)
		if bErr != nil {
			return nil, bErr
		}
		isAccepted = !blockedByTarget
	}
	prof, err := s.visibleProfile(ctx, view, targetUsers[0], isAccepted, false)
	if err != nil {
		return nil, err
	}
	if err := s.contacts.UpsertRelation(ctx, rel); err != nil {
		return nil, err
	}
	relDTO := toRelationDTO(rel, &prof)
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, ownerID, events.TypeContactRelationUpdated, relDTO)
	}
	return &dto.UpsertContactRelationResp{Relation: relDTO}, nil
}

func (s *service) RemoveContactRelation(ctx context.Context, req *dto.RemoveContactRelationReq) (*dto.RemoveContactRelationResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	ownerID := strings.TrimSpace(req.OwnerUserID)
	targetID := strings.TrimSpace(req.TargetUserID)
	if ownerID == "" || targetID == "" {
		return nil, errs.ErrArgs.WrapMsg("ownerUserID and targetUserID are required")
	}
	if err := s.contacts.RemoveRelation(ctx, ownerID, targetID); err != nil {
		return nil, err
	}
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, ownerID, events.TypeContactRelationUpdated, map[string]any{
			"ownerUserID":  ownerID,
			"targetUserID": targetID,
			"removed":      true,
		})
	}
	return &dto.RemoveContactRelationResp{Removed: true}, nil
}

func (s *service) ManageContactGroup(ctx context.Context, req *dto.ManageContactGroupReq) (*dto.ManageContactGroupResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	ownerID := strings.TrimSpace(req.OwnerUserID)
	action := strings.ToLower(strings.TrimSpace(req.Action))
	if ownerID == "" {
		return nil, errs.ErrArgs.WrapMsg("ownerUserID is required")
	}
	var affected *dto.ContactGroupDTO
	switch action {
	case "create":
		name := strings.TrimSpace(req.Name)
		if name == "" || len([]rune(name)) > 32 {
			return nil, errs.ErrArgs.WrapMsg("group name must be 1..32 characters")
		}
		g := &model.ContactGroup{
			GroupID:     "grp_" + uuid.New().String()[:12],
			OwnerUserID: ownerID,
			Name:        name,
			SortOrder:   req.SortOrder,
		}
		if err := s.contacts.UpsertGroup(ctx, g); err != nil {
			return nil, err
		}
		affected = &dto.ContactGroupDTO{GroupID: g.GroupID, Name: g.Name, SortOrder: g.SortOrder, UpdatedAtMs: g.UpdatedAt}
	case "rename", "reorder":
		groupID := strings.TrimSpace(req.GroupID)
		name := strings.TrimSpace(req.Name)
		if groupID == "" || name == "" {
			return nil, errs.ErrArgs.WrapMsg("groupID and name are required")
		}
		g := &model.ContactGroup{
			GroupID:     groupID,
			OwnerUserID: ownerID,
			Name:        name,
			SortOrder:   req.SortOrder,
		}
		if err := s.contacts.UpsertGroup(ctx, g); err != nil {
			return nil, err
		}
		affected = &dto.ContactGroupDTO{GroupID: g.GroupID, Name: g.Name, SortOrder: g.SortOrder, UpdatedAtMs: g.UpdatedAt}
	case "delete":
		groupID := strings.TrimSpace(req.GroupID)
		if groupID == "" {
			return nil, errs.ErrArgs.WrapMsg("groupID is required")
		}
		if err := s.contacts.DeleteGroup(ctx, ownerID, groupID); err != nil {
			return nil, err
		}
	default:
		return nil, errs.ErrArgs.WrapMsg("unsupported action: " + action)
	}

	groups, err := s.contacts.ListGroups(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	out := make([]dto.ContactGroupDTO, 0, len(groups))
	for _, g := range groups {
		out = append(out, dto.ContactGroupDTO{
			GroupID:     g.GroupID,
			Name:        g.Name,
			SortOrder:   g.SortOrder,
			UpdatedAtMs: g.UpdatedAt,
		})
	}
	return &dto.ManageContactGroupResp{Group: affected, Groups: out}, nil
}

func (s *service) SendContactRequest(ctx context.Context, req *dto.SendContactRequestReq) (*dto.SendContactRequestResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	fromID := strings.TrimSpace(req.FromUserID)
	toID := strings.TrimSpace(req.ToUserID)
	if fromID == "" || toID == "" || fromID == toID {
		return nil, errs.ErrArgs.WrapMsg("invalid fromUserID or toUserID")
	}
	users, err := s.users.FindByUserIDs(ctx, []string{fromID, toID})
	if err != nil {
		return nil, err
	}
	userMap := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userMap[u.UserID] = u
		}
	}
	if userMap[toID] == nil {
		return nil, errs.ErrUserIDNotFound.WrapMsg("target user not found")
	}
	blocked, err := s.contacts.IsBlocked(ctx, toID, fromID)
	if err != nil {
		return nil, err
	}
	if blocked {
		return nil, errs.ErrContactBlocked.WrapMsg("cannot send contact request")
	}
	sender, err := s.profileView(ctx, fromID)
	if err != nil {
		return nil, err
	}
	senderProfiles, err := s.contactProfiles(ctx, sender, userMap, false)
	if err != nil {
		return nil, err
	}
	if pending, err := s.contacts.FindPendingRequest(ctx, fromID, toID); err != nil {
		return nil, err
	} else if pending != nil {
		reqDTO := s.buildRequestDTO(pending, senderProfiles)
		return &dto.SendContactRequestResp{Request: &reqDTO}, nil
	}

	greeting := strings.TrimSpace(req.Greeting)
	if len([]rune(greeting)) > 120 {
		greeting = string([]rune(greeting)[:120])
	}
	record := &model.ContactRequest{
		RequestID:  "creq_" + uuid.New().String()[:12],
		FromUserID: fromID,
		ToUserID:   toID,
		Greeting:   greeting,
		Status:     model.ContactRequestPending,
		CreatedAt:  time.Now().UnixMilli(),
	}
	recipient, err := s.profileView(ctx, toID)
	if err != nil {
		return nil, err
	}
	recipientProfiles, err := s.contactProfiles(ctx, recipient, userMap, false)
	if err != nil {
		return nil, err
	}
	if err := s.contacts.CreateRequest(ctx, record); err != nil {
		return nil, err
	}
	reqDTO := s.buildRequestDTO(record, senderProfiles)
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, toID, events.TypeContactRequestReceived, s.buildRequestDTO(record, recipientProfiles))
	}
	return &dto.SendContactRequestResp{Request: &reqDTO}, nil
}

func (s *service) HandleContactRequest(ctx context.Context, req *dto.HandleContactRequestReq) (*dto.HandleContactRequestResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	opID := strings.TrimSpace(req.OperatorUserID)
	reqID := strings.TrimSpace(req.RequestID)
	if opID == "" || reqID == "" {
		return nil, errs.ErrArgs.WrapMsg("operatorUserID and requestID are required")
	}
	record, err := s.contacts.GetRequest(ctx, reqID)
	if err != nil {
		if errs.IsCode(err, errs.RecordNotFoundError) {
			return nil, errs.ErrContactRequestNotFound.WrapMsg("contact request not found")
		}
		return nil, err
	}
	if record.ToUserID != opID {
		return nil, errs.ErrMeetingAuthCheck.WrapMsg("not authorized to handle this contact request")
	}
	if record.Status != model.ContactRequestPending {
		return nil, errs.ErrContactRequestAlreadyHandled.WrapMsg("contact request already handled")
	}

	now := time.Now().UnixMilli()
	newStatus := model.ContactRequestRejected
	if req.Accept {
		newStatus = model.ContactRequestAccepted
	}
	users, err := s.users.FindByUserIDs(ctx, []string{record.FromUserID, record.ToUserID})
	if err != nil {
		return nil, err
	}
	userMap := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userMap[u.UserID] = u
		}
	}
	recipient, err := s.profileView(ctx, opID)
	if err != nil {
		return nil, err
	}
	fromView, err := s.profileView(ctx, record.FromUserID)
	if err != nil {
		return nil, err
	}
	forRecipient, err := s.contactProfiles(ctx, recipient, userMap, req.Accept)
	if err != nil {
		return nil, err
	}
	forSender, err := s.contactProfiles(ctx, fromView, userMap, req.Accept)
	if err != nil {
		return nil, err
	}

	var relTo, relFrom *model.ContactRelation
	runAtomic := func(txCtx context.Context) error {
		updated, uErr := s.contacts.UpdateRequestStatus(txCtx, reqID, model.ContactRequestPending, newStatus, now)
		if uErr != nil {
			return uErr
		}
		if !updated {
			return errs.ErrContactRequestAlreadyHandled.WrapMsg("contact request already handled")
		}
		if req.Accept {
			var relErr error
			relTo, relErr = s.contacts.EnsurePersonalContact(txCtx, record.ToUserID, record.FromUserID)
			if relErr != nil {
				return relErr
			}
			relFrom, relErr = s.contacts.EnsurePersonalContact(txCtx, record.FromUserID, record.ToUserID)
			if relErr != nil {
				return relErr
			}
		}
		return nil
	}
	if s.txRunner != nil {
		if err := s.txRunner.Transaction(ctx, runAtomic); err != nil {
			return nil, err
		}
	} else {
		if err := runAtomic(ctx); err != nil {
			if !errs.IsCode(err, errs.ContactRequestAlreadyHandledError) {
				_, _ = s.contacts.UpdateRequestStatus(context.WithoutCancel(ctx), reqID, newStatus, model.ContactRequestPending, 0)
			}
			return nil, err
		}
	}
	record.Status = newStatus
	record.HandledAt = now
	reqDTO := s.buildRequestDTO(record, forRecipient)

	var relDTO *dto.ContactRelationDTO
	if req.Accept {
		d := toRelationDTO(relTo, forRecipient[record.FromUserID])
		relDTO = &d

		if s.eventHub != nil {
			_, _ = s.eventHub.PublishDurableEvent(ctx, record.FromUserID, events.TypeContactRelationUpdated, toRelationDTO(relFrom, forSender[record.ToUserID]))
			_, _ = s.eventHub.PublishDurableEvent(ctx, record.ToUserID, events.TypeContactRelationUpdated, d)
		}
	}
	if s.eventHub != nil {
		_, _ = s.eventHub.PublishDurableEvent(ctx, record.FromUserID, events.TypeContactRequestHandled, s.buildRequestDTO(record, forSender))
		_, _ = s.eventHub.PublishDurableEvent(ctx, record.ToUserID, events.TypeContactRequestHandled, reqDTO)
	}
	return &dto.HandleContactRequestResp{
		Request:  reqDTO,
		Relation: relDTO,
	}, nil
}

func (s *service) ListContactRequests(ctx context.Context, req *dto.ListContactRequestsReq) (*dto.ListContactRequestsResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	if s.users == nil {
		return nil, errs.ErrInternalServer.WrapMsg("user store unavailable")
	}
	userID := strings.TrimSpace(req.UserID)
	if userID == "" {
		return nil, errs.ErrArgs.WrapMsg("userID is required")
	}
	records, err := s.contacts.ListRequests(ctx, userID, req.Limit)
	if err != nil {
		return nil, err
	}
	idSet := make(map[string]struct{}, len(records)*2)
	var ids []string
	for _, r := range records {
		for _, id := range []string{r.FromUserID, r.ToUserID} {
			if _, ok := idSet[id]; !ok {
				idSet[id] = struct{}{}
				ids = append(ids, id)
			}
		}
	}
	users, err := s.users.FindByUserIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	userMap := make(map[string]*model.User, len(users))
	for _, u := range users {
		if u != nil {
			userMap[u.UserID] = u
		}
	}
	view, err := s.profileView(ctx, userID)
	if err != nil {
		return nil, err
	}
	rels, err := s.contacts.ListRelations(ctx, userID, 0)
	if err != nil {
		return nil, err
	}
	acceptedCandidates := make([]*model.ContactRelation, 0, len(rels))
	for _, r := range rels {
		if r != nil && !r.IsBlocked && acceptedRelation(r) {
			if _, needed := userMap[r.TargetUserID]; needed {
				acceptedCandidates = append(acceptedCandidates, r)
			}
		}
	}
	acceptedPeers, err := s.acceptedAndUnblockedSet(ctx, userID, acceptedCandidates)
	if err != nil {
		return nil, err
	}
	needDeptIDs := make([]string, 0, len(userMap))
	for id := range userMap {
		if view.needsSharedCheck(acceptedPeers[id]) {
			needDeptIDs = append(needDeptIDs, id)
		}
	}
	deptMap, err := s.preloadUserDepts(ctx, view, needDeptIDs)
	if err != nil {
		return nil, err
	}
	profiles := make(map[string]*dto.UserProfileDTO, len(userMap))
	for id, u := range userMap {
		p := view.projectWithDepts(u, deptMap[id], acceptedPeers[id], false)
		profiles[id] = &p
	}
	out := make([]dto.ContactRequestDTO, 0, len(records))
	var pendingCount int64
	for _, r := range records {
		if r.ToUserID == userID && (r.Status == model.ContactRequestPending || r.Status == model.ContactRequestAccepting) {
			pendingCount++
		}
		out = append(out, s.buildRequestDTO(r, profiles))
	}
	return &dto.ListContactRequestsResp{
		Requests:     out,
		PendingCount: pendingCount,
	}, nil
}

func (s *service) CheckBlocked(ctx context.Context, req *dto.CheckBlockedReq) (*dto.CheckBlockedResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	blocked, err := s.contacts.IsBlocked(ctx, req.OwnerUserID, req.TargetUserID)
	if err != nil {
		return nil, err
	}
	return &dto.CheckBlockedResp{Blocked: blocked}, nil
}

// FilterWatchablePresenceTargets returns the authorized subset of targetUserIDs whose presence
// viewerUserID may watch (self, non-blocked personal contacts, and org-visible colleagues).
func (s *service) FilterWatchablePresenceTargets(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]struct{}, error) {
	viewer := strings.TrimSpace(viewerUserID)
	allowed := make(map[string]struct{})
	if viewer == "" {
		return allowed, nil
	}
	allowed[viewer] = struct{}{}

	candidates := make([]string, 0, len(targetUserIDs))
	seen := make(map[string]struct{}, len(targetUserIDs))
	for _, raw := range targetUserIDs {
		id := strings.TrimSpace(raw)
		if id == "" || id == viewer {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		candidates = append(candidates, id)
	}
	if len(candidates) == 0 {
		return allowed, nil
	}

	rels, err := s.contacts.ListRelations(ctx, viewer, 0)
	if err != nil {
		return nil, err
	}
	personalAccepted := make(map[string]struct{}, len(rels))
	blockedByViewer := make(map[string]struct{})
	for _, r := range rels {
		if r == nil {
			continue
		}
		tid := strings.TrimSpace(r.TargetUserID)
		if tid == "" {
			continue
		}
		if r.IsBlocked {
			blockedByViewer[tid] = struct{}{}
			continue
		}
		if r.SourceType == model.ContactSourcePersonalAdd {
			personalAccepted[tid] = struct{}{}
		}
	}

	nonBlocked := make([]string, 0, len(candidates))
	for _, tid := range candidates {
		if _, blocked := blockedByViewer[tid]; blocked {
			continue
		}
		nonBlocked = append(nonBlocked, tid)
	}
	if len(nonBlocked) == 0 {
		return allowed, nil
	}
	blockingViewer, err := s.contacts.FindUsersBlockingViewer(ctx, nonBlocked, viewer)
	if err != nil {
		return nil, err
	}
	remaining := make([]string, 0, len(nonBlocked))
	for _, tid := range nonBlocked {
		if blockingViewer[tid] {
			continue
		}
		if _, ok := personalAccepted[tid]; ok {
			allowed[tid] = struct{}{}
			continue
		}
		remaining = append(remaining, tid)
	}
	if len(remaining) == 0 {
		return allowed, nil
	}

	depts, _, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	if len(depts) == 0 {
		return allowed, nil
	}
	hasOrg, canViewAll, ownDeptSet, err := s.resolveUserOrgVisibility(ctx, viewer, depts)
	if err != nil {
		return nil, err
	}
	if !hasOrg {
		return allowed, nil
	}

	validDepts := make(map[string]struct{}, len(depts))
	for _, d := range depts {
		if d != nil && d.DeptID != "" {
			validDepts[d.DeptID] = struct{}{}
		}
	}
	deptLinks, err := s.contacts.ListUsersDepartments(ctx, remaining)
	if err != nil {
		return nil, err
	}
	for _, tid := range remaining {
		links := deptLinks[tid]
		for _, link := range links {
			if link == nil {
				continue
			}
			if canViewAll {
				if _, ok := validDepts[link.DeptID]; ok {
					allowed[tid] = struct{}{}
					break
				}
			} else if _, ok := ownDeptSet[link.DeptID]; ok {
				allowed[tid] = struct{}{}
				break
			}
		}
	}
	return allowed, nil
}

// ProjectPublicUsersInfo applies viewer-scoped directory visibility and batch data minimization
// for POST /user/get_users_info. Email and Phone are always omitted from batch public info.
func (s *service) ProjectPublicUsersInfo(ctx context.Context, viewerUserID string, users []*model.User) (map[string]*dto.UserPublicInfo, error) {
	out := make(map[string]*dto.UserPublicInfo, len(users))
	if len(users) == 0 {
		return out, nil
	}
	viewer := strings.TrimSpace(viewerUserID)
	if viewer == "" {
		for _, u := range users {
			if u == nil || u.Status == model.UserStatusDisabled {
				continue
			}
			safeAvatar := urlguard.SanitizeAvatarURL(u.AvatarURL)
			out[u.UserID] = &dto.UserPublicInfo{
				UserID:    u.UserID,
				Nickname:  u.Nickname,
				FaceURL:   safeAvatar,
				AvatarURL: safeAvatar,
			}
		}
		return out, nil
	}

	view, err := s.profileView(ctx, viewer)
	if err != nil {
		return nil, err
	}
	rels, err := s.contacts.ListRelations(ctx, viewer, 0)
	if err != nil {
		return nil, err
	}
	acceptedPeers := make(map[string]bool, len(rels))
	for _, r := range rels {
		if r != nil && !r.IsBlocked && acceptedRelation(r) {
			if tid := strings.TrimSpace(r.TargetUserID); tid != "" {
				acceptedPeers[tid] = true
			}
		}
	}

	otherIDs := make([]string, 0, len(users))
	acceptedCheckIDs := make([]string, 0)
	for _, u := range users {
		if u == nil || u.UserID == viewer || u.Status == model.UserStatusDisabled {
			continue
		}
		otherIDs = append(otherIDs, u.UserID)
		if acceptedPeers[u.UserID] {
			acceptedCheckIDs = append(acceptedCheckIDs, u.UserID)
		}
	}
	var blockingViewer map[string]bool
	if len(acceptedCheckIDs) > 0 {
		blockingViewer, err = s.contacts.FindUsersBlockingViewer(ctx, acceptedCheckIDs, viewer)
		if err != nil {
			return nil, err
		}
	}
	var deptMap map[string][]*model.UserDepartmentMember
	if view.hasOrg && len(otherIDs) > 0 {
		deptMap, err = s.contacts.ListUsersDepartments(ctx, otherIDs)
		if err != nil {
			return nil, err
		}
	}

	for _, u := range users {
		if u == nil {
			continue
		}
		safeAvatar := urlguard.SanitizeAvatarURL(u.AvatarURL)
		if u.UserID == viewer {
			out[u.UserID] = &dto.UserPublicInfo{
				UserID:     u.UserID,
				Nickname:   u.Nickname,
				Account:    u.Account,
				FaceURL:    safeAvatar,
				AvatarURL:  safeAvatar,
				EmployeeNo: u.EmployeeNo,
				JobTitle:   u.JobTitle,
				Signature:  u.Signature,
				Status:     u.Status,
			}
			continue
		}
		if u.Status == model.UserStatusDisabled {
			continue
		}

		isAccepted := acceptedPeers[u.UserID] && !blockingViewer[u.UserID]

		orgVisible := false
		if view.hasOrg {
			for _, link := range deptMap[u.UserID] {
				if link == nil {
					continue
				}
				if !view.restricted {
					if _, validDept := view.names[link.DeptID]; validDept {
						orgVisible = true
						break
					}
				} else if _, sharedDept := view.own[link.DeptID]; sharedDept {
					orgVisible = true
					break
				}
			}
		}

		if !isAccepted && !orgVisible {
			out[u.UserID] = &dto.UserPublicInfo{
				UserID:    u.UserID,
				Nickname:  u.Nickname,
				FaceURL:   safeAvatar,
				AvatarURL: safeAvatar,
			}
			continue
		}

		p := view.projectWithDepts(u, deptMap[u.UserID], isAccepted, true)
		out[u.UserID] = &dto.UserPublicInfo{
			UserID:     p.UserID,
			Nickname:   p.Nickname,
			Account:    p.Account,
			FaceURL:    p.AvatarURL,
			AvatarURL:  p.AvatarURL,
			EmployeeNo: p.EmployeeNo,
			JobTitle:   p.JobTitle,
			Signature:  p.Signature,
		}
	}
	return out, nil
}

func (s *service) contactProfiles(ctx context.Context, view profileView, users map[string]*model.User, accepted bool) (map[string]*dto.UserProfileDTO, error) {
	needDeptIDs := make([]string, 0, len(users))
	if view.needsSharedCheck(accepted) {
		for id := range users {
			needDeptIDs = append(needDeptIDs, id)
		}
	}
	deptMap, err := s.preloadUserDepts(ctx, view, needDeptIDs)
	if err != nil {
		return nil, err
	}
	profiles := make(map[string]*dto.UserProfileDTO, len(users))
	for id, u := range users {
		p := view.projectWithDepts(u, deptMap[id], accepted, false)
		profiles[id] = &p
	}
	return profiles, nil
}

func (s *service) buildRequestDTO(r *model.ContactRequest, profiles map[string]*dto.UserProfileDTO) dto.ContactRequestDTO {
	status := r.Status
	if status == model.ContactRequestAccepting {
		status = model.ContactRequestPending
	}
	reqDTO := dto.ContactRequestDTO{
		RequestID:   r.RequestID,
		FromUserID:  r.FromUserID,
		ToUserID:    r.ToUserID,
		Greeting:    r.Greeting,
		Status:      status,
		CreatedAtMs: r.CreatedAt,
		HandledAtMs: r.HandledAt,
	}
	reqDTO.FromProfile = profiles[r.FromUserID]
	reqDTO.ToProfile = profiles[r.ToUserID]
	return reqDTO
}
