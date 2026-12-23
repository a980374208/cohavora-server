// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// Opt in with COHAVORA_TEST_RS_URI pointing at a real replica set; uses an isolated temporary database.
func TestOrgFenceReplicaSetIntegration(t *testing.T) {
	uri := os.Getenv("COHAVORA_TEST_RS_URI")
	if uri == "" {
		t.Skip("COHAVORA_TEST_RS_URI is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	raw, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Disconnect(context.Background())
	dbName := fmt.Sprintf("cohavora_test_fence_%d", time.Now().UnixNano())
	db := raw.Database(dbName)
	defer func() { _ = db.Drop(context.Background()) }()

	client := &Client{client: raw, database: db}
	if err := RequireTransactions(ctx, client); err != nil {
		t.Fatalf("RequireTransactions: %v", err)
	}
	cm, err := NewContactMongo(db)
	if err != nil {
		t.Fatal(err)
	}
	runner := NewTxRunner(client).(repo.StrictTxRunner)

	seed := func(ver int64, names ...string) {
		var depts []*model.OrgDepartment
		var members []*model.UserDepartmentMember
		for i, n := range names {
			depts = append(depts, &model.OrgDepartment{DeptID: n, Name: n, AncestorPath: "/", SortOrder: int32(i)})
			members = append(members, &model.UserDepartmentMember{DeptID: n, UserID: "u_" + n})
		}
		err := runner.TransactionStrict(ctx, func(txCtx context.Context) error {
			v, e := cm.ClaimOrgWriteFence(txCtx, 0, false, ver)
			if e != nil {
				return e
			}
			return cm.ReplaceOrgSnapshotFenced(txCtx, depts, members, v)
		})
		if err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	seed(100, "a", "b")

	t.Run("stale_writer_is_fenced", func(t *testing.T) {
		_, v, err := cm.ListDepartments(ctx)
		if err != nil || v < 100 {
			t.Fatalf("ListDepartments v=%d err=%v", v, err)
		}
		// Writer B commits V+1 first.
		err = runner.TransactionStrict(ctx, func(txCtx context.Context) error {
			nv, e := cm.ClaimOrgWriteFence(txCtx, v, true, v+1)
			if e != nil {
				return e
			}
			return cm.ReplaceOrgSnapshotFenced(txCtx, []*model.OrgDepartment{{DeptID: "new", Name: "new", AncestorPath: "/"}},
				[]*model.UserDepartmentMember{{DeptID: "new", UserID: "leader", IsLeader: true}}, nv)
		})
		if err != nil {
			t.Fatalf("writer B: %v", err)
		}
		// Stale writer A (still holding version v) must be rejected and must not overwrite.
		err = runner.TransactionStrict(ctx, func(txCtx context.Context) error {
			nv, e := cm.ClaimOrgWriteFence(txCtx, v, true, v+1)
			if e != nil {
				return e
			}
			return cm.ReplaceOrgSnapshotFenced(txCtx, []*model.OrgDepartment{{DeptID: "stale", Name: "stale", AncestorPath: "/"}}, nil, nv)
		})
		if !errors.Is(err, repo.ErrOrgWriteSuperseded) {
			t.Fatalf("stale writer err = %v, want ErrOrgWriteSuperseded", err)
		}
		depts, _, _ := cm.ListDepartments(ctx)
		if len(depts) != 1 || depts[0].DeptID != "new" {
			t.Fatalf("stale write leaked: %+v", depts)
		}
		members, _ := cm.ListAllDepartmentMembers(ctx)
		if len(members) != 1 || !members[0].IsLeader {
			t.Fatalf("members overwritten: %+v", members)
		}
	})

	t.Run("concurrent_claims_single_winner", func(t *testing.T) {
		_, v, _ := cm.ListDepartments(ctx)
		const n = 8
		var wg sync.WaitGroup
		var mu sync.Mutex
		wins, superseded := 0, 0
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				err := runner.TransactionStrict(ctx, func(txCtx context.Context) error {
					nv, e := cm.ClaimOrgWriteFence(txCtx, v, true, v+1)
					if e != nil {
						return e
					}
					name := fmt.Sprintf("w%d", i)
					return cm.ReplaceOrgSnapshotFenced(txCtx, []*model.OrgDepartment{{DeptID: name, Name: name, AncestorPath: "/"}}, nil, nv)
				})
				mu.Lock()
				defer mu.Unlock()
				switch {
				case err == nil:
					wins++
				case errors.Is(err, repo.ErrOrgWriteSuperseded):
					superseded++
				default:
					t.Errorf("writer %d unexpected err: %v", i, err)
				}
			}(i)
		}
		wg.Wait()
		if wins != 1 || superseded != n-1 {
			t.Fatalf("wins=%d superseded=%d, want 1/%d", wins, superseded, n-1)
		}
		depts, _, _ := cm.ListDepartments(ctx)
		if len(depts) != 1 {
			t.Fatalf("expected exactly one winner snapshot, got %d depts", len(depts))
		}
	})

	t.Run("rollback_leaves_no_partial_state", func(t *testing.T) {
		before, vBefore, _ := cm.ListDepartments(ctx)
		boom := errors.New("injected failure after fence+write")
		err := runner.TransactionStrict(ctx, func(txCtx context.Context) error {
			nv, e := cm.ClaimOrgWriteFence(txCtx, vBefore, true, vBefore+1)
			if e != nil {
				return e
			}
			if e := cm.ReplaceOrgSnapshotFenced(txCtx, []*model.OrgDepartment{{DeptID: "ghost", Name: "ghost", AncestorPath: "/"}}, nil, nv); e != nil {
				return e
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v", err)
		}
		after, vAfter, _ := cm.ListDepartments(ctx)
		if vAfter != vBefore || len(after) != len(before) || after[0].DeptID != before[0].DeptID {
			t.Fatalf("rollback leaked: before=%v/%d after=%v/%d", before, vBefore, after, vAfter)
		}
	})

	t.Run("snapshot_reads_never_tear_under_writes", func(t *testing.T) {
		// Seed a self-consistent baseline (1 dept + 1 matching member) before the writer starts.
		_, v0, _ := cm.ListDepartments(ctx)
		if err := runner.TransactionStrict(ctx, func(txCtx context.Context) error {
			nv, e := cm.ClaimOrgWriteFence(txCtx, v0, true, v0+1)
			if e != nil {
				return e
			}
			return cm.ReplaceOrgSnapshotFenced(txCtx,
				[]*model.OrgDepartment{{DeptID: "base", Name: "base", AncestorPath: "/"}},
				[]*model.UserDepartmentMember{{DeptID: "base", UserID: "m_base"}}, nv)
		}); err != nil {
			t.Fatalf("baseline seed: %v", err)
		}
		stop := make(chan struct{})
		var wwg sync.WaitGroup
		wwg.Add(1)
		go func() {
			defer wwg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				_, v, _ := cm.ListDepartments(ctx)
				name := fmt.Sprintf("s%d", i)
				_ = runner.TransactionStrict(ctx, func(txCtx context.Context) error {
					nv, e := cm.ClaimOrgWriteFence(txCtx, v, true, v+1)
					if e != nil {
						return e
					}
					return cm.ReplaceOrgSnapshotFenced(txCtx,
						[]*model.OrgDepartment{{DeptID: name, Name: name, AncestorPath: "/"}},
						[]*model.UserDepartmentMember{{DeptID: name, UserID: "m_" + name}}, nv)
				})
			}
		}()
		torn := 0
		for i := 0; i < 150; i++ {
			err := runner.ReadSnapshot(ctx, func(rCtx context.Context) error {
				depts, ver, e := cm.ListDepartments(rCtx)
				if e != nil {
					return e
				}
				members, e := cm.ListAllDepartmentMembers(rCtx)
				if e != nil {
					return e
				}
				if len(depts) != 1 || len(members) != 1 || members[0].DeptID != depts[0].DeptID || depts[0].Version > ver {
					torn++
				}
				return nil
			})
			if err != nil {
				t.Errorf("ReadSnapshot: %v", err)
				break
			}
		}
		close(stop)
		wwg.Wait()
		if torn != 0 {
			t.Fatalf("observed %d torn snapshot reads", torn)
		}
	})
}
