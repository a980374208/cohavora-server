// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package org implements founder-managed organization tree snapshots, compact delta commits,
// crash-recoverable WAL writes, and paginated organization directory read models.
package org

import (
	"context"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
)

const (
	orgWriteLockTTL         = 30 * time.Second
	orgWriteLockWaitTimeout = 15 * time.Second
)

// SessionRevoker revokes all active sessions for a target user when needed by admin workflows.
type SessionRevoker interface {
	RevokeAllUserSessions(ctx context.Context, req *dto.RevokeAllUserSessionsReq) (*dto.RevokeAllUserSessionsResp, error)
}

// OrgPageStore provides aggregated overview and paginated query operations for the admin console.
type OrgPageStore interface {
	GetOverviewCounts(ctx context.Context, deptIDs []string) (*OrgOverviewCounts, error)
	QueryUsers(ctx context.Context, req *OrgUserPageQuery) (*OrgUsersQueryResp, error)
	QueryEmployeeRecords(ctx context.Context, req *OrgEmployeeRecordsQuery) (*OrgEmployeeRecordsResp, error)
}

// OrgJournalStore persists and replays pending WAL write plans in `org_meta`.
type OrgJournalStore interface {
	Pending(ctx context.Context) (*OrgWritePlan, error)
	Save(ctx context.Context, plan *OrgWritePlan) error
	Finish(ctx context.Context, key string) error
}

// Service defines the organization management service API.
type Service interface {
	ResumeOrgWrite(ctx context.Context) (applied bool, treeVersion int64, err error)
	WithOrgWriteLockAndResume(ctx context.Context, fn func(context.Context) error) error
	GetOrgSnapshot(ctx context.Context) (*OrgSnapshotResp, error)
	ApplyOrgSnapshot(ctx context.Context, operatorUserID, operatorAccount string, req *ApplyOrgSnapshotReq) (*ApplyOrgSnapshotResp, error)
	CommitOrgChanges(ctx context.Context, operatorUserID, operatorAccount string, req *CommitOrgChangesReq) (*CommitOrgChangesResp, error)
	UpsertDepartment(ctx context.Context, req *UpsertDepartmentReq) (*UpsertDepartmentResp, error)
	GetOrgOverview(ctx context.Context) (*OrgOverviewResp, error)
	GetOrgMemberships(ctx context.Context, page int64) (*OrgMembershipsResp, error)
	QueryOrgUsers(ctx context.Context, req *OrgUserPageQuery) (*OrgUsersQueryResp, error)
	GetOrgEmployeeRecords(ctx context.Context, page int64) (*OrgEmployeeRecordsResp, error)
	QueryOrgEmployeeRecords(ctx context.Context, req *OrgEmployeeRecordsQuery) (*OrgEmployeeRecordsResp, error)
}

// Dependencies configures an org Service instance.
type Dependencies struct {
	Users          repo.UserStore
	Contacts       repo.ContactDB
	Redis          goredis.UniversalClient
	EventHub       *events.Hub
	TxRunner       repo.TxRunner
	SessionRevoker SessionRevoker
	PageStore      OrgPageStore
	Journal        OrgJournalStore
	Logger         *zap.Logger
}

type service struct {
	users          repo.UserStore
	contacts       repo.ContactDB
	rdb            goredis.UniversalClient
	eventHub       *events.Hub
	txRunner       repo.TxRunner
	sessionRevoker SessionRevoker
	pageStore      OrgPageStore
	journal        OrgJournalStore
	logger         *zap.Logger
	orgMu          sync.RWMutex
}

// New constructs an organization Service from deps.
func New(deps Dependencies) (Service, error) {
	if deps.Contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("contact store is required")
	}
	log := deps.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &service{
		users:          deps.Users,
		contacts:       deps.Contacts,
		rdb:            deps.Redis,
		eventHub:       deps.EventHub,
		txRunner:       deps.TxRunner,
		sessionRevoker: deps.SessionRevoker,
		pageStore:      deps.PageStore,
		journal:        deps.Journal,
		logger:         log,
	}, nil
}

func (s *service) strictTxRunner() repo.StrictTxRunner {
	if s == nil || s.txRunner == nil {
		return nil
	}
	strict, ok := s.txRunner.(repo.StrictTxRunner)
	if !ok {
		return nil
	}
	return strict
}

func (s *service) withOrgWriteLock(ctx context.Context, fn func(context.Context) error) error {
	return s.withOrgWriteLockTimeout(ctx, orgWriteLockWaitTimeout, fn)
}

func (s *service) withOrgWriteLockTimeout(ctx context.Context, wait time.Duration, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.orgMu.Lock()
	defer s.orgMu.Unlock()

	workCtx := ctx
	if s.rdb != nil {
		lockCtx, cancel := context.WithTimeout(ctx, wait)
		leaseCtx, release, err := rediskeys.AcquireDistributedLockContext(
			lockCtx,
			s.rdb,
			rediskeys.OrgWriteLockKey(),
			orgWriteLockTTL,
			25*time.Millisecond,
		)
		cancel()
		if err != nil {
			return errs.WrapMsg(err, "acquire organization write lock failed")
		}
		defer release()
		var stopLeaseWatch func() bool
		workCtx, stopLeaseWatch = deriveWorkContextFromLease(ctx, leaseCtx)
		defer stopLeaseWatch()
	}
	return fn(workCtx)
}

func deriveWorkContextFromLease(callerCtx, leaseCtx context.Context) (context.Context, func() bool) {
	workCtx, cancelWork := context.WithCancelCause(callerCtx)
	stop := context.AfterFunc(leaseCtx, func() {
		cancelWork(context.Cause(leaseCtx))
	})
	return workCtx, func() bool {
		stopped := stop()
		cancelWork(nil)
		return stopped
	}
}

func (s *service) WithOrgWriteLockAndResume(ctx context.Context, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
		if err := s.finishPendingOrgWrite(lockCtx); err != nil {
			return err
		}
		if fn == nil {
			return nil
		}
		return fn(lockCtx)
	})
}

func (s *service) ResumeOrgWrite(ctx context.Context) (bool, int64, error) {
	if s.journal == nil {
		return false, 0, nil
	}
	var (
		p       *OrgWritePlan
		version int64
	)
	// A crashed writer cannot release its lease. Startup must outwait a
	// full lease without extending the lock budget for ordinary requests.
	if err := s.withOrgWriteLockTimeout(ctx, orgWriteLockTTL+orgWriteLockWaitTimeout, func(lockCtx context.Context) error {
		var rErr error
		p, version, rErr = s.resumeOrgWrite(lockCtx)
		return rErr
	}); err != nil {
		return false, 0, err
	}
	if p == nil {
		return false, 0, nil
	}
	if s.eventHub != nil {
		_ = s.eventHub.PublishOrgTreeUpdated(ctx, version)
	}
	return true, version, nil
}

func (s *service) GetOrgSnapshot(ctx context.Context) (*OrgSnapshotResp, error) {
	var resp *OrgSnapshotResp
	err := s.withSettledOrgRead(ctx, func(readCtx context.Context) error {
		var bErr error
		resp, bErr = s.buildOrgSnapshotData(readCtx)
		return bErr
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) ApplyOrgSnapshot(ctx context.Context, operatorUserID, operatorAccount string, req *ApplyOrgSnapshotReq) (*ApplyOrgSnapshotResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("invalid org snapshot payload")
	}
	version, notified, updatedUsersCount, _, err := s.applyOrgChanges(ctx, operatorUserID, operatorAccount, *req, false)
	if err != nil {
		return nil, err
	}
	// buildOrgSnapshotData is read-only and returns the newly applied state under the same orgMu lock or right after.
	snap, err := s.GetOrgSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &ApplyOrgSnapshotResp{
		OrgCode:                       snap.OrgCode,
		TreeVersion:                   version,
		MemberVisibility:              snap.MemberVisibility,
		CrossDepartmentProfileDetails: snap.CrossDepartmentProfileDetails,
		OrgTreeMemberCounts:           snap.OrgTreeMemberCounts,
		Departments:                   snap.Departments,
		Members:                       snap.Members,
		Users:                         snap.Users,
		EmployeeRecords:               snap.EmployeeRecords,
		Notified:                      notified,
		UpdatedUsersCount:             updatedUsersCount,
	}, nil
}

func (s *service) CommitOrgChanges(ctx context.Context, operatorUserID, operatorAccount string, req *CommitOrgChangesReq) (*CommitOrgChangesResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("invalid org commit payload")
	}
	version, notified, updatedUsersCount, remap, err := s.applyOrgChanges(ctx, operatorUserID, operatorAccount, *req, true)
	if err != nil {
		return nil, err
	}
	return &CommitOrgChangesResp{
		TreeVersion:       version,
		Notified:          notified,
		UpdatedUsersCount: updatedUsersCount,
		DepartmentIDs:     remap,
	}, nil
}

func (s *service) UpsertDepartment(ctx context.Context, req *UpsertDepartmentReq) (*UpsertDepartmentResp, error) {
	if req == nil || strings.TrimSpace(req.Path) == "" {
		return nil, errs.ErrArgs.WrapMsg("department path is required")
	}
	if s.contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("contact storage unavailable")
	}
	var (
		depts []*model.OrgDepartment
		ver   int64
	)
	strictTx := s.strictTxRunner()
	if err := s.withOrgWriteLock(ctx, func(lockCtx context.Context) error {
		if err := s.finishPendingOrgWrite(lockCtx); err != nil {
			return err
		}
		run := func(opCtx context.Context) error {
			var err error
			if strictTx != nil {
				if fenceDB, ok := s.contacts.(repo.OrgFenceDB); ok {
					ver, err = fenceDB.ClaimOrgWriteFence(opCtx, 0, false, time.Now().UnixMilli())
					if err != nil {
						return err
					}
				}
			}
			depts, err = s.contacts.EnsureDepartmentPath(opCtx, req.Path)
			if err != nil {
				return err
			}
			var sortVersion int64
			if len(depts) > 0 && req.SortOrder != 0 && req.SortOrder != depts[len(depts)-1].SortOrder {
				leaf := depts[len(depts)-1]
				leaf.SortOrder = req.SortOrder
				sortVersion = ver
				if sortVersion == 0 {
					sortVersion = max(time.Now().UnixMilli(), leaf.Version+1, leaf.UpdatedAt+1)
				}
				leaf.Version, leaf.UpdatedAt = sortVersion, sortVersion
				if err := s.contacts.UpsertDepartment(opCtx, leaf); err != nil {
					return err
				}
			}
			if strictTx != nil && ver > 0 {
				for _, d := range depts {
					if d != nil && (d.Version != ver || d.UpdatedAt != ver) {
						d.Version = ver
						d.UpdatedAt = ver
						if err := s.contacts.UpsertDepartment(opCtx, d); err != nil {
							return err
						}
					}
				}
				return nil
			}
			ver, err = s.contacts.BumpOrgTreeVersion(opCtx, max(time.Now().UnixMilli(), sortVersion))
			return err
		}
		if strictTx != nil {
			return strictTx.TransactionStrict(lockCtx, func(txCtx context.Context) error {
				depts = nil
				ver = 0
				return run(txCtx)
			})
		}
		return run(lockCtx)
	}); err != nil {
		return nil, err
	}
	if s.eventHub != nil && ver > 0 {
		postCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_ = s.eventHub.PublishOrgTreeUpdated(postCtx, ver)
		cancel()
	}
	out := make([]OrgDeptPayload, 0, len(depts))
	for _, d := range depts {
		if d == nil {
			continue
		}
		out = append(out, OrgDeptPayload{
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
	return &UpsertDepartmentResp{
		Departments: out,
		TreeVersion: ver,
	}, nil
}

func (s *service) GetOrgOverview(ctx context.Context) (*OrgOverviewResp, error) {
	var resp *OrgOverviewResp
	err := s.withSettledOrgRead(ctx, func(readCtx context.Context) error {
		if s.pageStore == nil {
			return errs.ErrInternalServer.WrapMsg("organization reader unavailable")
		}
		var err error
		resp, err = s.orgOverview(readCtx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *service) orgOverview(ctx context.Context) (*OrgOverviewResp, error) {
	depts, version, err := s.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	deptList := make([]OrgDeptPayload, 0, len(depts))
	deptIDs := make([]string, 0, len(depts))
	for _, d := range depts {
		deptIDs = append(deptIDs, d.DeptID)
		deptList = append(deptList, OrgDeptPayload{
			DeptID:           d.DeptID,
			DeptCode:         d.DeptCode,
			Name:             d.Name,
			ParentID:         d.ParentID,
			AncestorPath:     d.AncestorPath,
			SortOrder:        d.SortOrder,
			MemberVisibility: model.NormalizeDeptMemberVisibility(d.MemberVisibility),
			Version:          d.Version,
		})
	}
	counts, err := s.pageStore.GetOverviewCounts(ctx, deptIDs)
	if err != nil {
		return nil, err
	}
	if counts == nil {
		counts = &OrgOverviewCounts{}
	}
	if counts.DepartmentCounts == nil {
		counts.DepartmentCounts = []OrgDepartmentCounts{}
	}
	if counts.TreeMemberGroups == nil {
		counts.TreeMemberGroups = []OrgTreeMemberGroup{}
	}
	var orgCode string
	if len(depts) > 0 {
		orgCode, err = s.contacts.GetOrgCode(ctx)
		if err != nil {
			return nil, err
		}
	}
	visibility, err := s.contacts.GetOrgMemberVisibility(ctx)
	if err != nil {
		return nil, err
	}
	visibility = model.NormalizeOrgMemberVisibility(visibility)
	details, err := s.contacts.GetCrossDepartmentProfileDetails(ctx)
	if err != nil {
		return nil, err
	}
	treeCounts, err := s.contacts.GetOrgTreeMemberCounts(ctx)
	if err != nil {
		return nil, err
	}
	return &OrgOverviewResp{
		TreeVersion:                   version,
		OrgCode:                       orgCode,
		Departments:                   deptList,
		DepartmentCounts:              counts.DepartmentCounts,
		TreeMemberGroups:              counts.TreeMemberGroups,
		UserCount:                     counts.UserCount,
		OrgUserCount:                  counts.OrgUserCount,
		RecordCount:                   counts.RecordCount,
		MemberVisibility:              visibility,
		CrossDepartmentProfileDetails: details,
		OrgTreeMemberCounts:           treeCounts,
	}, nil
}

func (s *service) GetOrgMemberships(ctx context.Context, _ int64) (*OrgMembershipsResp, error) {
	var version int64
	var rows []OrgMemberPayload
	err := s.withSettledOrgRead(ctx, func(readCtx context.Context) error {
		depts, v, err := s.contacts.ListDepartments(readCtx)
		if err != nil {
			return err
		}
		links, err := s.contacts.ListAllDepartmentMembers(readCtx)
		if err != nil {
			return err
		}
		version = v
		deptIDs := make(map[string]bool, len(depts))
		for _, dept := range depts {
			deptIDs[dept.DeptID] = true
		}
		rows = make([]OrgMemberPayload, 0, len(links))
		for _, m := range links {
			if deptIDs[m.DeptID] {
				rows = append(rows, OrgMemberPayload{
					DeptID:    m.DeptID,
					UserID:    m.UserID,
					IsLeader:  m.IsLeader,
					SortOrder: m.SortOrder,
				})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &OrgMembershipsResp{
		TreeVersion: version,
		Members:     rows,
	}, nil
}

func (s *service) QueryOrgUsers(ctx context.Context, req *OrgUserPageQuery) (*OrgUsersQueryResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("invalid user page query")
	}
	var resp *OrgUsersQueryResp
	err := s.withSettledOrgRead(ctx, func(readCtx context.Context) error {
		if s.pageStore == nil {
			return errs.ErrInternalServer.WrapMsg("organization reader unavailable")
		}
		var err error
		resp, err = s.pageStore.QueryUsers(readCtx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	if resp != nil && resp.Rows == nil {
		resp.Rows = []OrgUserPageRow{}
	}
	return resp, nil
}

func (s *service) GetOrgEmployeeRecords(ctx context.Context, page int64) (*OrgEmployeeRecordsResp, error) {
	return s.QueryOrgEmployeeRecords(ctx, &OrgEmployeeRecordsQuery{Page: page})
}

func (s *service) QueryOrgEmployeeRecords(ctx context.Context, req *OrgEmployeeRecordsQuery) (*OrgEmployeeRecordsResp, error) {
	if req == nil {
		req = &OrgEmployeeRecordsQuery{}
	}
	var resp *OrgEmployeeRecordsResp
	err := s.withSettledOrgRead(ctx, func(readCtx context.Context) error {
		if s.pageStore == nil {
			return errs.ErrInternalServer.WrapMsg("organization reader unavailable")
		}
		var err error
		resp, err = s.pageStore.QueryEmployeeRecords(readCtx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	if resp != nil && resp.Rows == nil {
		resp.Rows = []OrgEmployeeRecordPayload{}
	}
	return resp, nil
}
