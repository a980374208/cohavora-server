// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package admin

import (
	"context"
	"slices"
	"testing"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/xlsx"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func TestImportUsersDepartmentIdentity(t *testing.T) {
	ctx := context.Background()
	newService := func(contacts *stubAdminContactDB) (*Service, *stubAdminUserStore) {
		users := newStubAdminUserStore()
		return NewService(Options{
			Users:    users,
			Contacts: contacts,
			HashFunc: func(string) (string, error) { return "hashed", nil },
		}), users
	}

	t.Run("editor path keeps identity and canonical names", func(t *testing.T) {
		leaf := model.OrgDepartment{DeptID: "dept_editor", ParentID: "dept_root", Name: "Core", DeptCode: "D00042", SortOrder: 7, MemberVisibility: "own_dept"}
		before := leaf
		contacts := &stubAdminContactDB{depts: []*model.OrgDepartment{
			{DeptID: "dept_root", Name: "Eng", DeptCode: "D00041"},
			&leaf,
			{DeptID: "dept_other", Name: "Core", DeptCode: "D00043"},
		}}
		svc, users := newService(contacts)
		resp, err := svc.ImportUsers(ctx, []xlsx.ImportUserRow{
			{Account: "one", Password: "Password1", Department: " eng // CORE ", IsLeader: "true"},
			{Account: "two", Password: "Password2", Department: "ENG/core"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.CreatedDeptPaths) != 0 || len(contacts.depts) != 3 || *contacts.depts[1] != before {
			t.Fatalf("import changed existing departments: created=%v count=%d", resp.CreatedDeptPaths, len(contacts.depts))
		}
		for _, account := range []string{"one", "two"} {
			u, err := users.GetByAccount(ctx, account)
			if err != nil || !slices.Equal(u.PrimaryDeptIDs, []string{leaf.DeptID}) {
				t.Fatalf("expected %s in editor department, err=%v", account, err)
			}
			members, _ := contacts.ListUserDepartments(ctx, u.UserID)
			records, _ := contacts.ListUserEmployeeRecords(ctx, u.UserID)
			if len(members) != 1 || members[0].DeptID != leaf.DeptID || members[0].IsLeader != (account == "one") ||
				len(records) != 1 || !slices.Equal(records[0].DeptNames, []string{leaf.Name}) {
				t.Fatalf("wrong membership or record for %s", account)
			}
		}
	})

	t.Run("new children share the existing and newly created prefixes", func(t *testing.T) {
		contacts := &stubAdminContactDB{depts: []*model.OrgDepartment{
			{DeptID: "dept_editor", Name: "Eng", DeptCode: "D00041"},
		}}
		svc, users := newService(contacts)
		resp, err := svc.ImportUsers(ctx, []xlsx.ImportUserRow{
			{Account: "one", Password: "Password1", Department: "eng/Core/API"},
			{Account: "two", Password: "Password2", Department: "ENG/core/QA"},
			{Account: "three", Password: "Password3", Department: "Eng/CORE/api"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(resp.CreatedDeptPaths, []string{"eng/Core/API", "ENG/core/QA"}) || len(contacts.depts) != 4 {
			t.Fatalf("wrong created paths: %v count=%d", resp.CreatedDeptPaths, len(contacts.depts))
		}
		core, api, qa := contacts.depts[1], contacts.depts[2], contacts.depts[3]
		if core.ParentID != "dept_editor" || api.ParentID != core.DeptID || qa.ParentID != core.DeptID {
			t.Fatal("case variants duplicated an ancestor")
		}
		for account, want := range map[string]string{"one": api.DeptID, "two": qa.DeptID, "three": api.DeptID} {
			u, err := users.GetByAccount(ctx, account)
			if err != nil || !slices.Equal(u.PrimaryDeptIDs, []string{want}) {
				t.Fatalf("wrong department for %s, err=%v", account, err)
			}
		}
	})

	t.Run("ambiguous second path rejected before any writes", func(t *testing.T) {
		contacts := &stubAdminContactDB{depts: []*model.OrgDepartment{
			{DeptID: "dept_root", Name: "Eng"},
			{DeptID: "dept_editor", ParentID: "dept_root", Name: "Core"},
			{DeptID: "dept_import", ParentID: "dept_root", Name: "CORE"},
		}}
		svc, users := newService(contacts)
		_, err := svc.ImportUsers(ctx, []xlsx.ImportUserRow{
			{Account: "one", Password: "Password1", Department: "Sales"},
			{Account: "two", Password: "Password2", Department: "Eng/Core"},
		})
		if !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("ambiguous department accepted: %v", err)
		}
		if contacts.ensureCalls != 0 || contacts.bumpCalls != 0 || len(users.byID) != 0 || len(contacts.members) != 0 {
			t.Fatal("ambiguous department caused partial import")
		}
	})
}
