// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package org

import (
	"context"
	"testing"
	"time"

	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestUpsertDepartmentSortVersion(t *testing.T) {
	ctx := context.Background()
	// Simulate a previous writer with a clock ahead of this process.
	base := time.Now().Add(time.Hour).UnixMilli()
	for _, tc := range []struct {
		name        string
		sort        int32
		treeVersion int64
		strict      bool
	}{
		{"changed", 9, base + 10, false},
		{"tree behind department", 9, base - 10, false},
		{"unchanged", 5, base + 10, false},
		{"omitted", 0, base + 10, false},
		{"fenced", 9, base + 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := model.OrgDepartment{
				DeptID: "dept_import", DeptCode: "D00001", Name: "Eng",
				SortOrder: 5, MemberVisibility: "own_dept", Version: base, UpdatedAt: base,
			}
			contacts := &stubContactDB{version: tc.treeVersion, depts: []*model.OrgDepartment{cloneOrgDept(&before)}}
			deps := Dependencies{Contacts: contacts, Journal: &testOrgJournal{}}
			if tc.strict {
				deps.Contacts = &fencedStubContactDB{stubContactDB: contacts}
				deps.TxRunner = &fakeStrictTxRunner{}
			}
			svc, err := New(deps)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := svc.UpsertDepartment(ctx, &UpsertDepartmentReq{Path: "Eng", SortOrder: tc.sort})
			if err != nil {
				t.Fatal(err)
			}
			after, err := contacts.GetDepartment(ctx, before.DeptID)
			if err != nil || len(resp.Departments) != 1 || resp.Departments[0].Version != after.Version || after.Version > resp.TreeVersion {
				t.Fatalf("inconsistent department version: %v, %+v", err, resp)
			}
			if tc.sort == 0 || tc.sort == before.SortOrder {
				if *after != before {
					t.Fatalf("unchanged sort rewrote department: %+v", after)
				}
				return
			}
			if after.SortOrder != tc.sort || after.Version <= before.Version || after.UpdatedAt <= before.UpdatedAt ||
				(tc.strict && (after.Version != resp.TreeVersion || after.UpdatedAt != resp.TreeVersion)) {
				t.Fatalf("sort change did not advance department version: %+v, tree=%d", after, resp.TreeVersion)
			}
		})
	}
}
