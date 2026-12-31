// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestEnsureDepartmentPathIdentity(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	ctx := context.Background()
	root := bson.D{
		{Key: "dept_id", Value: "dept_editor"},
		{Key: "name", Value: "Eng"},
		{Key: "dept_code", Value: "D00001"},
		{Key: "ancestor_path", Value: "/"},
	}
	departments := func(docs ...bson.D) bson.D {
		return mtest.CreateCursorResponse(0, "test.org_department", mtest.FirstBatch, docs...)
	}
	code := mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{{Key: "code", Value: "O00001"}})

	mt.Run("editor identity and settings preserved", func(mt *mtest.T) {
		c := newContactCollections(mt.DB)
		mt.AddMockResponses(departments(root, bson.D{
			{Key: "dept_id", Value: "dept_leaf"},
			{Key: "parent_id", Value: "dept_editor"},
			{Key: "name", Value: "Core"},
			{Key: "dept_code", Value: "D00002"},
			{Key: "sort_order", Value: int32(11)},
			{Key: "member_visibility", Value: "own_dept"},
			{Key: "version", Value: int64(27)},
		}), code)
		path, err := c.EnsureDepartmentPath(ctx, " eng / CORE ")
		if err != nil || len(path) != 2 {
			mt.Fatalf("resolve editor path: len=%d err=%v", len(path), err)
		}
		leaf := path[1]
		if leaf.DeptID != "dept_leaf" || leaf.Name != "Core" || leaf.DeptCode != "D00002" ||
			leaf.SortOrder != 11 || leaf.MemberVisibility != "own_dept" || leaf.Version != 27 {
			mt.Fatalf("editor fields changed: %+v", leaf)
		}
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName != "find" {
				mt.Fatalf("unexpected command for existing path: %s", evt.CommandName)
			}
		}
	})

	for _, tc := range []struct{ name, parent, currentName string }{
		{"renamed", "dept_editor", "Platform"},
		{"moved", "dept_elsewhere", "Core"},
	} {
		mt.Run(tc.name, func(mt *mtest.T) {
			c := newContactCollections(mt.DB)
			oldID := deterministicDeptID("dept_editor", "Core")
			old := &model.OrgDepartment{DeptID: oldID, ParentID: tc.parent, Name: tc.currentName, DeptCode: "D00002", SortOrder: 19}
			catalog := repo.NewDepartmentCatalog([]*model.OrgDepartment{
				{DeptID: "dept_editor", Name: "Eng", DeptCode: "D00001"},
				{DeptID: "dept_elsewhere", Name: "Sales", DeptCode: "D00003"},
				old,
			})
			mt.AddMockResponses(
				code,
				mtest.CreateSuccessResponse(bson.E{Key: "value", Value: bson.D{{Key: "seq", Value: int64(4)}}}),
				departments(),
				mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
			)
			path, err := c.EnsureDepartmentPathInCatalog(ctx, "eng/Core", catalog)
			if err != nil || len(path) != 2 {
				mt.Fatalf("reimport old path: len=%d err=%v", len(path), err)
			}
			leaf := path[1]
			if leaf.DeptID == "" || leaf.DeptID == oldID || leaf.DeptCode != "D00004" || leaf.ParentID != "dept_editor" ||
				leaf.AncestorPath != "/dept_editor/" || leaf.Name != "Core" {
				mt.Fatalf("wrong new identity: %+v", leaf)
			}
			inserts := 0
			for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
				switch evt.CommandName {
				case "update", "delete":
					mt.Fatalf("existing data rewritten: %s", evt.CommandName)
				case "insert":
					docs, err := evt.Command.Lookup("documents").Array().Values()
					if err != nil || len(docs) != 1 || docs[0].Document().Lookup("dept_id").StringValue() != leaf.DeptID {
						mt.Fatalf("unexpected department insert: count=%d err=%v", len(docs), err)
					}
					inserts++
				}
			}
			if inserts != 1 || old.Name != tc.currentName || old.ParentID != tc.parent || old.SortOrder != 19 {
				mt.Fatal("expected one new department and unchanged old identity")
			}
		})
	}

	mt.Run("legacy duplicate rejected before writes", func(mt *mtest.T) {
		c := newContactCollections(mt.DB)
		mt.AddMockResponses(departments(root, bson.D{
			{Key: "dept_id", Value: "dept_legacy"},
			{Key: "name", Value: " ENG "},
		}))
		_, err := c.EnsureDepartmentPath(ctx, "Eng/Child")
		if !errs.IsCode(err, errs.ArgsError) {
			mt.Fatalf("expected ambiguous path error, got %v", err)
		}
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName != "find" {
				mt.Fatalf("unexpected command for ambiguous path: %s", evt.CommandName)
			}
		}
	})
}
