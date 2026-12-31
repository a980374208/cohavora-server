// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"io"
	"sync/atomic"

	lklivekit "github.com/livekit/protocol/livekit"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/infra/livekit"
	"github.com/a980374208/cohavora-server/internal/infra/push"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/xlsx"
	"github.com/a980374208/cohavora-server/internal/repo"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
	adminsvc "github.com/a980374208/cohavora-server/internal/service/admin"
	agentsvc "github.com/a980374208/cohavora-server/internal/service/agent"
	"github.com/a980374208/cohavora-server/internal/service/call"
	dmsvc "github.com/a980374208/cohavora-server/internal/service/dm"
	guildsvc "github.com/a980374208/cohavora-server/internal/service/guild"
	meetingsvc "github.com/a980374208/cohavora-server/internal/service/meeting"
	orgsvc "github.com/a980374208/cohavora-server/internal/service/org"
	usersvc "github.com/a980374208/cohavora-server/internal/service/user"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp"
	"github.com/a980374208/cohavora-server/internal/transport/publichttp"
	"github.com/a980374208/cohavora-server/internal/transport/ws"
)

// Compile-time assertions confirming adapter compatibility with transport and service contracts.
var (
	_ agentsvc.AgentRTC               = (*agentRTCAdapter)(nil)
	_ push.TokenStore                 = (*pushTokenStoreAdapter)(nil)
	_ orgsvc.OrgJournalStore          = (*orgJournalAdapter)(nil)
	_ orgsvc.OrgPageStore             = (*orgPageStoreAdapter)(nil)
	_ adminhttp.OrgService            = (*adminOrgAdapter)(nil)
	_ publichttp.UserAccountService   = (*userAccountAdapter)(nil)
	_ publichttp.MeetingService       = (*meetingServiceAdapter)(nil)
	_ publichttp.GuildService         = (*guildsvc.Service)(nil)
	_ publichttp.DirectMessageService = (*dmsvc.Service)(nil)
	_ publichttp.WebhookService       = (*guildsvc.Service)(nil)
	_ ws.GuildMembershipFinder        = (*guildsvc.Service)(nil)
	_ adminhttp.AdminService          = (*adminServiceAdapter)(nil)
	_ adminhttp.FounderVerifier       = (*adminServiceAdapter)(nil)
	_ adminhttp.UserImporter          = (*adminServiceAdapter)(nil)
	_ call.CallMeetingCreator         = (*deferredMeetingCreator)(nil)
)

type deferredMeetingCreator struct {
	target atomic.Pointer[meetingsvc.Service]
}

func (d *deferredMeetingCreator) set(svc *meetingsvc.Service) {
	d.target.Store(svc)
}

func (d *deferredMeetingCreator) CreateImmediateMeeting(ctx context.Context, req *dto.CreateImmediateMeetingReq) (*dto.CreateImmediateMeetingResp, error) {
	svc := d.target.Load()
	if svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("meeting service unavailable")
	}
	return svc.CreateImmediateMeeting(ctx, req)
}

func (d *deferredMeetingCreator) CreateDirectCallMeeting(ctx context.Context, req *dto.CreateDirectCallMeetingReq) (*dto.CreateDirectCallMeetingResp, error) {
	svc := d.target.Load()
	if svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("meeting service unavailable")
	}
	return svc.CreateDirectCallMeeting(ctx, req)
}

type agentRTCAdapter struct {
	rtc livekit.MeetingRTC
}

func (a *agentRTCAdapter) RoomExists(ctx context.Context, roomID string) (string, error) {
	return a.rtc.RoomExists(ctx, roomID)
}

func (a *agentRTCAdapter) GetRoom(ctx context.Context, roomID string) (*lklivekit.Room, error) {
	return a.rtc.GetRoom(ctx, roomID)
}

func (a *agentRTCAdapter) ListParticipants(ctx context.Context, roomID string) ([]*lklivekit.ParticipantInfo, error) {
	return a.rtc.ListParticipants(ctx, roomID)
}

func (a *agentRTCAdapter) ListOnlineAgents(ctx context.Context, roomID string) ([]agentsvc.OnlineAgentInfo, error) {
	src, err := a.rtc.ListOnlineAgents(ctx, roomID)
	if err != nil {
		return nil, err
	}
	out := make([]agentsvc.OnlineAgentInfo, 0, len(src))
	for _, item := range src {
		out = append(out, agentsvc.OnlineAgentInfo{
			Identity:       item.Identity,
			Name:           item.Name,
			OwnerUserID:    item.OwnerUserID,
			Role:           item.Role,
			State:          item.State,
			TargetLanguage: item.TargetLanguage,
		})
	}
	return out, nil
}

func (a *agentRTCAdapter) GetAgentJoinToken(ctx context.Context, opts agentsvc.AgentTokenOptions) (string, string, int64, error) {
	return a.rtc.GetAgentJoinToken(ctx, livekit.AgentTokenOptions{
		RoomID:         opts.RoomID,
		AgentIdentity:  opts.AgentIdentity,
		DisplayName:    opts.DisplayName,
		OwnerUserID:    opts.OwnerUserID,
		Role:           opts.Role,
		SourceLanguage: opts.SourceLanguage,
		TargetLanguage: opts.TargetLanguage,
		TTLSeconds:     opts.TTLSeconds,
	})
}

func (a *agentRTCAdapter) RemoveParticipant(ctx context.Context, roomID, userID string) error {
	return a.rtc.RemoveParticipant(ctx, roomID, userID)
}

func (a *agentRTCAdapter) KickParticipant(ctx context.Context, roomID, identity string) error {
	if revocable, ok := a.rtc.(livekit.RevocableAdmission); ok {
		return revocable.KickParticipant(ctx, roomID, identity)
	}
	return a.rtc.RemoveParticipant(ctx, roomID, identity)
}

type pushTokenStoreAdapter struct {
	db repo.PushTokenDB
}

func (p *pushTokenStoreAdapter) FindByUserID(ctx context.Context, userID string) ([]*push.DeviceToken, error) {
	rows, err := p.db.FindByUserID(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := make([]*push.DeviceToken, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		out = append(out, &push.DeviceToken{
			UserID:      row.UserID,
			DeviceID:    row.DeviceID,
			Platform:    row.Platform,
			Provider:    row.Provider,
			Token:       row.Token,
			AppID:       row.AppID,
			Sandbox:     row.Sandbox,
			UpdatedAtMs: row.UpdatedAtMs,
		})
	}
	return out, nil
}

func (p *pushTokenStoreAdapter) DeleteByProviderToken(ctx context.Context, provider, token string) error {
	return p.db.DeleteByProviderToken(ctx, provider, token)
}

type orgJournalAdapter struct {
	db *mongorepo.OrgJournalDB
}

func (j *orgJournalAdapter) Pending(ctx context.Context) (*orgsvc.OrgWritePlan, error) {
	if j == nil || j.db == nil {
		return nil, nil
	}
	doc, err := j.db.LoadPendingOrgWrite(ctx)
	if err != nil || doc == nil {
		return nil, err
	}
	plan, err := orgsvc.DecodeOrgWritePlan(doc.Plan)
	if err != nil {
		return nil, err
	}
	if plan != nil && plan.RequestKey == "" {
		plan.RequestKey = doc.Key
	}
	return plan, nil
}

func (j *orgJournalAdapter) Save(ctx context.Context, plan *orgsvc.OrgWritePlan) error {
	if j == nil || j.db == nil {
		return errs.ErrInternalServer.WrapMsg("organization journal unavailable")
	}
	raw, err := orgsvc.EncodeOrgWritePlan(plan)
	if err != nil {
		return err
	}
	key := ""
	if plan != nil {
		key = plan.RequestKey
	}
	return j.db.SavePendingOrgWrite(ctx, key, raw)
}

func (j *orgJournalAdapter) Finish(ctx context.Context, key string) error {
	if j == nil || j.db == nil {
		return nil
	}
	return j.db.DeletePendingOrgWrite(ctx, key)
}

type orgPageStoreAdapter struct {
	reader *mongorepo.OrgPageReader
}

func (o *orgPageStoreAdapter) GetOverviewCounts(ctx context.Context, _ []string) (*orgsvc.OrgOverviewCounts, error) {
	if o == nil || o.reader == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	res, err := o.reader.GetOrgOverview(ctx)
	if err != nil {
		return nil, err
	}
	deptCounts := make([]orgsvc.OrgDepartmentCounts, 0, len(res.DepartmentCounts))
	for _, item := range res.DepartmentCounts {
		deptCounts = append(deptCounts, orgsvc.OrgDepartmentCounts{
			DeptID:  item.DeptID,
			Members: item.Members,
			Leaders: item.Leaders,
		})
	}
	groups := make([]orgsvc.OrgTreeMemberGroup, 0, len(res.TreeMemberGroups))
	for _, g := range res.TreeMemberGroups {
		groups = append(groups, orgsvc.OrgTreeMemberGroup{
			DeptIDs: append([]string(nil), g.DeptIDs...),
			Count:   g.Count,
		})
	}
	return &orgsvc.OrgOverviewCounts{
		DepartmentCounts: deptCounts,
		TreeMemberGroups: groups,
		UserCount:        res.UserCount,
		OrgUserCount:     res.OrgUserCount,
		RecordCount:      res.RecordCount,
	}, nil
}

func (o *orgPageStoreAdapter) QueryUsers(ctx context.Context, req *orgsvc.OrgUserPageQuery) (*orgsvc.OrgUsersQueryResp, error) {
	if o == nil || o.reader == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	if req == nil {
		req = &orgsvc.OrgUserPageQuery{}
	}
	res, err := o.reader.QueryOrgUsers(ctx, mongorepo.OrgUserPageQuery{
		Page:                req.Page,
		Search:              req.Search,
		Scope:               req.Scope,
		Department:          req.Department,
		Include:             req.Include,
		Exclude:             req.Exclude,
		LeaderInclude:       req.LeaderInclude,
		LeaderExclude:       req.LeaderExclude,
		SearchDepartmentIDs: req.SearchDepartmentIDs,
		SearchDeptInclude:   req.SearchDeptInclude,
		SearchDeptExclude:   req.SearchDeptExclude,
		DraftTitles:         req.DraftTitles,
	})
	if err != nil {
		return nil, err
	}
	rows := make([]orgsvc.OrgUserPageRow, 0, len(res.Rows))
	for _, r := range res.Rows {
		memberships := make([]orgsvc.OrgMemberPayload, 0, len(r.Memberships))
		for _, m := range r.Memberships {
			memberships = append(memberships, orgsvc.OrgMemberPayload{
				DeptID:    m.DeptID,
				UserID:    m.UserID,
				IsLeader:  m.IsLeader,
				SortOrder: m.SortOrder,
			})
		}
		rows = append(rows, orgsvc.OrgUserPageRow{
			AdminUserPayload: orgsvc.AdminUserPayload{
				UserID:         r.UserID,
				Account:        r.Account,
				Nickname:       r.Nickname,
				EmployeeNo:     r.EmployeeNo,
				Email:          r.Email,
				Phone:          r.Phone,
				JobTitle:       r.JobTitle,
				Signature:      r.Signature,
				PrimaryDeptIDs: append([]string(nil), r.PrimaryDeptIDs...),
				InOrgDirectory: r.InOrgDirectory,
				Status:         r.Status,
			},
			Memberships: memberships,
		})
	}
	return &orgsvc.OrgUsersQueryResp{
		Rows:     rows,
		Page:     res.Page,
		PageSize: res.PageSize,
		Total:    res.Total,
	}, nil
}

func (o *orgPageStoreAdapter) QueryEmployeeRecords(ctx context.Context, req *orgsvc.OrgEmployeeRecordsQuery) (*orgsvc.OrgEmployeeRecordsResp, error) {
	if o == nil || o.reader == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	if req == nil {
		req = &orgsvc.OrgEmployeeRecordsQuery{}
	}
	res, err := o.reader.GetOrgEmployeeRecords(ctx, mongorepo.OrgEmployeeRecordQuery{
		UserID: req.UserID,
		Status: req.Status,
		Search: req.Search,
		Page:   req.Page,
	})
	if err != nil {
		return nil, err
	}
	rows := make([]orgsvc.OrgEmployeeRecordPayload, 0, len(res.Rows))
	for _, r := range res.Rows {
		rows = append(rows, orgsvc.OrgEmployeeRecordPayload{
			RecordID:         r.RecordID,
			OrgCode:          r.OrgCode,
			EmployeeNo:       r.EmployeeNo,
			UserID:           r.UserID,
			Account:          r.Account,
			Nickname:         r.Nickname,
			JobTitle:         r.JobTitle,
			DeptNames:        append([]string(nil), r.DeptNames...),
			Status:           r.Status,
			JoinedAtMs:       r.JoinedAtMs,
			RemovedAtMs:      r.RemovedAtMs,
			RemovedReason:    r.RemovedReason,
			RemovedByAccount: r.RemovedByAccount,
		})
	}
	return &orgsvc.OrgEmployeeRecordsResp{
		Rows:     rows,
		Page:     res.Page,
		PageSize: res.PageSize,
		Total:    res.Total,
	}, nil
}

type adminOrgAdapter struct {
	svc orgsvc.Service
}

func convertOrgReq(req *adminhttp.ApplyOrgSnapshotReq) *orgsvc.ApplyOrgSnapshotReq {
	if req == nil {
		return &orgsvc.ApplyOrgSnapshotReq{}
	}
	// Omitted lists leave the tree untouched. An explicit [] requests replacement.
	var depts []orgsvc.OrgDeptPayload
	if req.Departments != nil {
		depts = make([]orgsvc.OrgDeptPayload, 0, len(req.Departments))
	}
	for _, d := range req.Departments {
		depts = append(depts, orgsvc.OrgDeptPayload{
			DeptID:           d.DeptID,
			DeptCode:         d.DeptCode,
			ParentID:         d.ParentID,
			Name:             d.Name,
			AncestorPath:     d.AncestorPath,
			SortOrder:        d.SortOrder,
			MemberVisibility: d.MemberVisibility,
			Version:          d.Version,
		})
	}
	var members []orgsvc.OrgMemberPayload
	if req.Members != nil {
		members = make([]orgsvc.OrgMemberPayload, 0, len(req.Members))
	}
	for _, m := range req.Members {
		members = append(members, orgsvc.OrgMemberPayload{
			DeptID:    m.DeptID,
			UserID:    m.UserID,
			IsLeader:  m.IsLeader,
			SortOrder: m.SortOrder,
		})
	}
	updates := make([]orgsvc.AdminUserUpdateInput, 0, len(req.UserUpdates))
	for _, u := range req.UserUpdates {
		updates = append(updates, orgsvc.AdminUserUpdateInput{
			UserID:   u.UserID,
			JobTitle: u.JobTitle,
		})
	}
	return &orgsvc.ApplyOrgSnapshotReq{
		ExpectedVersion:               req.ExpectedVersion,
		OrgTreeMemberCounts:           req.OrgTreeMemberCounts,
		CrossDepartmentProfileDetails: req.CrossDepartmentProfileDetails,
		Departments:                   depts,
		Members:                       members,
		UserUpdates:                   updates,
		RemovalReasons:                req.RemovalReasons,
		MemberVisibility:              req.MemberVisibility,
	}
}

func (a *adminOrgAdapter) GetSnapshot(ctx context.Context) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	return a.svc.GetOrgSnapshot(ctx)
}

func (a *adminOrgAdapter) ApplySnapshot(ctx context.Context, founderUserID, founderAccount string, req *adminhttp.ApplyOrgSnapshotReq) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	return a.svc.ApplyOrgSnapshot(ctx, founderUserID, founderAccount, convertOrgReq(req))
}

func (a *adminOrgAdapter) CommitChanges(ctx context.Context, founderUserID, founderAccount string, req *adminhttp.ApplyOrgSnapshotReq) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	return a.svc.CommitOrgChanges(ctx, founderUserID, founderAccount, convertOrgReq(req))
}

func (a *adminOrgAdapter) GetOverview(ctx context.Context) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	return a.svc.GetOrgOverview(ctx)
}

func (a *adminOrgAdapter) GetMemberships(ctx context.Context) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	return a.svc.GetOrgMemberships(ctx, 0)
}

func (a *adminOrgAdapter) QueryUsers(ctx context.Context, req *adminhttp.OrgUserPageQuery) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	if req == nil {
		req = &adminhttp.OrgUserPageQuery{}
	}
	return a.svc.QueryOrgUsers(ctx, &orgsvc.OrgUserPageQuery{
		Page:                req.Page,
		Search:              req.Search,
		Scope:               req.Scope,
		Department:          req.Department,
		Include:             req.Include,
		Exclude:             req.Exclude,
		LeaderInclude:       req.LeaderInclude,
		LeaderExclude:       req.LeaderExclude,
		SearchDepartmentIDs: req.SearchDepartmentIDs,
		SearchDeptInclude:   req.SearchDeptInclude,
		SearchDeptExclude:   req.SearchDeptExclude,
		DraftTitles:         req.DraftTitles,
	})
}

func (a *adminOrgAdapter) GetEmployeeRecords(ctx context.Context, req *adminhttp.EmployeeRecordsQuery) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	if req == nil {
		req = &adminhttp.EmployeeRecordsQuery{}
	}
	return a.svc.QueryOrgEmployeeRecords(ctx, &orgsvc.OrgEmployeeRecordsQuery{
		UserID: req.UserID,
		Status: req.Status,
		Search: req.Search,
		Page:   req.Page,
	})
}

func (a *adminOrgAdapter) UpsertDepartment(ctx context.Context, req *adminhttp.UpsertDepartmentReq) (any, error) {
	if a == nil || a.svc == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization service unavailable")
	}
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("department path is required")
	}
	return a.svc.UpsertDepartment(ctx, &orgsvc.UpsertDepartmentReq{
		Path:      req.Path,
		SortOrder: req.SortOrder,
	})
}

type userAccountAdapter struct {
	svc *usersvc.Service
}

func (u *userAccountAdapter) GetUsersInfo(ctx context.Context, req *dto.GetUsersInfoReq) (*dto.GetUsersInfoResp, error) {
	return u.svc.GetUsersPublicInfo(ctx, req)
}

type meetingServiceAdapter struct {
	*meetingsvc.Service
}

func (m *meetingServiceAdapter) RemoveParticipants(ctx context.Context, req *dto.RemoveMeetingParticipantsReq) (*dto.RemoveMeetingParticipantsResp, error) {
	return m.Service.RemoveMeetingParticipants(ctx, req)
}

type adminServiceAdapter struct {
	svc *adminsvc.Service
}

func (a *adminServiceAdapter) Login(ctx context.Context, req *dto.AdminLoginReq) (*dto.AdminLoginResp, error) {
	return a.svc.AdminLogin(ctx, req)
}

func (a *adminServiceAdapter) Logout(ctx context.Context, userID string) (*dto.AdminLogoutResp, error) {
	if err := a.svc.AdminLogout(ctx, userID); err != nil {
		return nil, err
	}
	return &dto.AdminLogoutResp{Ok: true}, nil
}

func (a *adminServiceAdapter) GetMe(ctx context.Context, founder *model.User) (*dto.AdminMeResp, error) {
	return a.svc.GetMe(ctx, founder), nil
}

func (a *adminServiceAdapter) FoundersCount() int {
	if a == nil || a.svc == nil {
		return 0
	}
	return a.svc.GetMe(context.Background(), nil).FoundersCount
}

func (a *adminServiceAdapter) VerifyFounderToken(ctx context.Context, rawToken string) (*model.User, error) {
	return a.svc.VerifyFounderToken(ctx, rawToken)
}

func (a *adminServiceAdapter) SetUserStatus(ctx context.Context, req *dto.SetUserAccountStatusReq) (*dto.SetUserAccountStatusResp, error) {
	return a.svc.SetUserStatus(ctx, req)
}

func (a *adminServiceAdapter) ForceLogout(ctx context.Context, req *dto.ForceLogoutUserReq) (*dto.RevokeAllUserSessionsResp, error) {
	return a.svc.ForceLogoutUser(ctx, req)
}

func (a *adminServiceAdapter) ImportUsersJSON(ctx context.Context, r io.Reader) (*dto.ImportUsersResp, error) {
	rows, err := xlsx.ParseJSON(r, xlsx.DefaultMaxImportRows)
	if err != nil {
		return nil, err
	}
	return a.svc.ImportUsers(ctx, rows)
}

func (a *adminServiceAdapter) ImportUsersXLSX(ctx context.Context, r io.Reader) (*dto.ImportUsersResp, error) {
	rows, err := xlsx.ParseXLSX(r, xlsx.DefaultMaxImportRows)
	if err != nil {
		return nil, err
	}
	return a.svc.ImportUsers(ctx, rows)
}
