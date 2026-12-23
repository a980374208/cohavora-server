// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package contact implements user profile projection, organization directory visibility,
// prefix search, personal contact relations, groups, and friend request workflows.
package contact

import (
	"context"

	"go.uber.org/zap"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/events"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// Service defines the contact, profile, and organization directory service API.
type Service interface {
	GetUserProfile(ctx context.Context, req *dto.GetUserProfileReq) (*dto.GetUserProfileResp, error)
	UpdateUserProfile(ctx context.Context, req *dto.UpdateUserProfileReq) (*dto.UpdateUserProfileResp, error)
	SearchDirectory(ctx context.Context, req *dto.SearchDirectoryReq) (*dto.SearchDirectoryResp, error)
	GetOrgTree(ctx context.Context, req *dto.GetOrgTreeReq) (*dto.GetOrgTreeResp, error)
	GetDeptMembers(ctx context.Context, req *dto.GetDeptMembersReq) (*dto.GetDeptMembersResp, error)
	SyncContactSnapshot(ctx context.Context, req *dto.SyncContactSnapshotReq) (*dto.SyncContactSnapshotResp, error)
	UpsertContactRelation(ctx context.Context, req *dto.UpsertContactRelationReq) (*dto.UpsertContactRelationResp, error)
	RemoveContactRelation(ctx context.Context, req *dto.RemoveContactRelationReq) (*dto.RemoveContactRelationResp, error)
	ManageContactGroup(ctx context.Context, req *dto.ManageContactGroupReq) (*dto.ManageContactGroupResp, error)
	SendContactRequest(ctx context.Context, req *dto.SendContactRequestReq) (*dto.SendContactRequestResp, error)
	HandleContactRequest(ctx context.Context, req *dto.HandleContactRequestReq) (*dto.HandleContactRequestResp, error)
	ListContactRequests(ctx context.Context, req *dto.ListContactRequestsReq) (*dto.ListContactRequestsResp, error)
	CheckBlocked(ctx context.Context, req *dto.CheckBlockedReq) (*dto.CheckBlockedResp, error)
	FilterWatchablePresenceTargets(ctx context.Context, viewerUserID string, targetUserIDs []string) (map[string]struct{}, error)
	ProjectPublicUsersInfo(ctx context.Context, viewerUserID string, users []*model.User) (map[string]*dto.UserPublicInfo, error)
}

// Dependencies configures a contact Service instance.
type Dependencies struct {
	Users    repo.UserStore
	Contacts repo.ContactDB
	TxRunner repo.TxRunner
	EventHub *events.Hub
	Logger   *zap.Logger
}

type service struct {
	users    repo.UserStore
	contacts repo.ContactDB
	txRunner repo.TxRunner
	eventHub *events.Hub
	logger   *zap.Logger
}

// New constructs a contact Service from deps.
func New(deps Dependencies) (Service, error) {
	if deps.Contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("contact store is required")
	}
	log := deps.Logger
	if log == nil {
		log = zap.NewNop()
	}
	return &service{
		users:    deps.Users,
		contacts: deps.Contacts,
		txRunner: deps.TxRunner,
		eventHub: deps.EventHub,
		logger:   log,
	}, nil
}

func (s *service) withOrgReadSnapshot(ctx context.Context, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strictTx, ok := s.txRunner.(repo.StrictTxRunner); ok && strictTx != nil {
		return strictTx.ReadSnapshot(ctx, fn)
	}
	return fn(ctx)
}
