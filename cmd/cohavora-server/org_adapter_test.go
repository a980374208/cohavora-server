// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/repo/model"
	orgsvc "github.com/a980374208/cohavora-server/internal/service/org"
	"github.com/a980374208/cohavora-server/internal/transport/adminhttp"
)

type orgAdapterContacts struct {
	*memContactDB
	counts *bool
}

func (c *orgAdapterContacts) SetOrgTreeMemberCounts(_ context.Context, enabled bool) error {
	c.counts = &enabled
	return nil
}

func TestOrgAdapterTreePresence(t *testing.T) {
	for _, tc := range []struct {
		name, route, body string
		reject, clear     bool
	}{
		{"settings only", "commit", `{"expectedVersion":7,"orgTreeMemberCounts":false}`, false, false},
		{"missing members", "commit", `{"expectedVersion":7,"departments":[]}`, true, false},
		{"missing departments", "commit", `{"expectedVersion":7,"members":[]}`, true, false},
		{"null members", "commit", `{"expectedVersion":7,"departments":[],"members":null}`, true, false},
		{"empty change", "commit", `{"expectedVersion":7}`, true, false},
		{"incomplete full snapshot", "apply", `{"expectedVersion":7,"departments":[]}`, true, false},
		{"settings on full endpoint", "apply", `{"expectedVersion":7,"orgTreeMemberCounts":true}`, true, false},
		{"explicit empty tree", "commit", `{"expectedVersion":7,"departments":[],"members":[]}`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contacts := &orgAdapterContacts{memContactDB: newMemContactDB()}
			contacts.treeVersion = 7
			contacts.depts = []*model.OrgDepartment{{DeptID: "root", Name: "HQ"}, {DeptID: "d", ParentID: "root", Name: "Engineering"}}
			contacts.members = []*model.UserDepartmentMember{{DeptID: "d", UserID: "u", IsLeader: true}}
			if tc.clear {
				// Exercise explicit replacement without requiring an employee departure.
				contacts.members = nil
			}
			svc, err := orgsvc.New(orgsvc.Dependencies{Contacts: contacts, Users: newMemUserStore(), Journal: &memOrgJournalStore{}})
			if err != nil {
				t.Fatal(err)
			}
			handler := adminhttp.NewOrgHandler(&adminOrgAdapter{svc: svc})
			r := gin.New()
			r.POST("/admin/org/commit", handler.CommitOrgChanges)
			r.POST("/admin/org/apply", handler.ApplyOrgSnapshot)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/admin/org/"+tc.route, strings.NewReader(tc.body)))
			var env testEnvelope
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
				t.Fatal(err)
			}
			if (env.ErrCode != 0) != tc.reject || (contacts.treeVersion == 7) != tc.reject {
				t.Fatalf("code=%d version=%d response=%s", env.ErrCode, contacts.treeVersion, w.Body)
			}
			if !tc.reject && !tc.clear && (contacts.counts == nil || *contacts.counts) {
				t.Fatal("settings-only commit did not persist false")
			}
			if tc.clear {
				if len(contacts.depts) != 0 || len(contacts.members) != 0 {
					t.Fatal("explicit empty snapshot did not clear the tree")
				}
			} else if len(contacts.depts) != 2 || contacts.depts[1].ParentID != "root" ||
				len(contacts.members) != 1 || contacts.members[0].UserID != "u" ||
				contacts.members[0].DeptID != "d" || !contacts.members[0].IsLeader {
				t.Fatal("organization hierarchy or membership was changed")
			}
		})
	}
}

func TestConvertOrgReqPreservesTree(t *testing.T) {
	var req adminhttp.ApplyOrgSnapshotReq
	if err := json.Unmarshal([]byte(`{"departments":[{"deptID":"d","name":"HQ"}],"members":[{"deptID":"d","userID":"u","isLeader":true}]}`), &req); err != nil {
		t.Fatal(err)
	}
	got := convertOrgReq(&req)
	if len(got.Departments) != 1 || got.Departments[0].DeptID != "d" || got.Departments[0].Name != "HQ" ||
		len(got.Members) != 1 || got.Members[0].DeptID != "d" || got.Members[0].UserID != "u" || !got.Members[0].IsLeader {
		t.Fatalf("unexpected conversion: %+v", got)
	}
}
