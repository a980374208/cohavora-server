// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"fmt"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
	goredis "github.com/redis/go-redis/v9"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/repo/model"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
	orgsvc "github.com/a980374208/cohavora-server/internal/service/org"
)

// Stop a real recovery process between acknowledged writes. The parent holds
// no service state and verifies the snapshot from a separate Mongo connection.
func TestOrgWALProcessRecovery(t *testing.T) {
	uri := os.Getenv("COHAVORA_TEST_MONGO_URI")
	if uri == "" {
		t.Skip("COHAVORA_TEST_MONGO_URI is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	opts := options.Client().ApplyURI(uri)
	childDB := os.Getenv("COHAVORA_WAL_CHILD_DB")
	// Use only a dedicated Redis instance: the lock key is shared across restarts.
	var realRedis *goredis.Client
	if addr := os.Getenv("COHAVORA_WAL_REDIS_ADDR"); addr != "" {
		realRedis = goredis.NewClient(&goredis.Options{Addr: addr})
		defer realRedis.Close()
		if n, err := realRedis.DBSize(ctx).Result(); err != nil || (childDB == "" && n != 0) {
			t.Fatalf("dedicated empty Redis required: keys=%d err=%v", n, err)
		}
	}
	var oldOwner string
	var earliestWrite time.Time
	if childDB != "" {
		stop := os.Getenv("COHAVORA_WAL_STOP")
		firstDept := true
		opts.SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if e.DatabaseName != childDB {
				return
			}
			coll, _ := e.Command.Lookup(e.CommandName).StringValueOK()
			if e.CommandName == "update" || e.CommandName == "delete" || e.CommandName == "insert" {
				if stop == "idle" {
					os.Exit(87)
				}
				if realRedis != nil {
					owner, err := realRedis.Get(ctx, rediskeys.OrgWriteLockKey()).Result()
					if err != nil || owner == "" || owner == oldOwner || time.Now().Before(earliestWrite) {
						fmt.Fprintln(os.Stderr, "write without a fresh lease or before old lease expiry")
						os.Exit(89)
					}
				}
			}
			if e.CommandName+"/"+coll == stop {
				if stop == "update/org_department" && firstDept {
					firstDept = false
					return
				}
				fmt.Println("WAL_KILL_READY")
				<-ctx.Done()
				os.Exit(88)
			}
		}})
	}
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())
	if childDB != "" {
		db := client.Database(childDB)
		contacts, err := mongorepo.NewContactMongo(db)
		if err != nil {
			t.Fatal(err)
		}
		var rdb goredis.UniversalClient
		if realRedis != nil {
			rdb = realRedis
		} else {
			rdb = startWiringMiniRedis(t)
		}
		if realRedis != nil && os.Getenv("COHAVORA_WAL_EXPECT_LOCK") == "true" {
			key := rediskeys.OrgWriteLockKey()
			oldOwner, err = realRedis.Get(ctx, key).Result()
			if err != nil || oldOwner == "" {
				t.Fatal("missing previous lock")
			}
			before := time.Now()
			remaining, err := realRedis.PTTL(ctx, key).Result()
			if err != nil || remaining <= 15*time.Second {
				t.Fatalf("insufficient lock TTL at startup: %v (%v)", remaining, err)
			}
			earliestWrite = before.Add(remaining - 100*time.Millisecond)
		}
		rtc := newMemMeetingRTC()
		rt, err := BuildRuntimeWithDeps(ctx, wiringRuntimeConfig(t), "all", nil, nil, RuntimeDeps{
			Users: newMemUserStore(), Meetings: newMemMeetingStore(), Contacts: contacts,
			PushTokens: &memPushTokenDB{}, Sessions: newMemSessionStore(), OrgPages: &memOrgPageStore{},
			OrgJournal: &orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)},
			RedisRaw:   rdb, RTC: rtc, Admission: rtc,
			SkipMongoConnect: true, SkipRedisConnect: true,
		})
		if os.Getenv("COHAVORA_WAL_STOP") == "blocked" {
			if err == nil || !strings.Contains(err.Error(), "recover pending organization write") || rt != nil {
				t.Fatal("startup accepted an unreadable commit marker")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := rt.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, stop := range []string{"update/org_department", "delete/user_department_member", "insert/user_department_member", "update/org_meta", "delete/org_meta"} {
		t.Run(stop, func(t *testing.T) {
			db := client.Database(fmt.Sprintf("cohavora_test_wal_%d", time.Now().UnixNano()))
			defer func() {
				if err := db.Drop(ctx); err != nil {
					t.Error(err)
				}
			}()
			contacts, err := mongorepo.NewContactMongo(db)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = contacts.ReplaceOrgSnapshot(ctx, []*model.OrgDepartment{{DeptID: "old", Name: "Old"}}, []*model.UserDepartmentMember{{DeptID: "old", UserID: "old"}}, 1); err != nil {
				t.Fatal(err)
			}
			journal := &orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)}
			plan := &orgsvc.OrgWritePlan{RequestKey: "recovery", Version: 2, Replace: true,
				Departments: []*model.OrgDepartment{
					{DeptID: "a", DeptCode: "D00001", Name: "总部", AncestorPath: "/a/", Version: 2, UpdatedAt: 2},
					{DeptID: "b", DeptCode: "D00002", ParentID: "a", Name: "研发", AncestorPath: "/a/b/", SortOrder: 3, Version: 2, UpdatedAt: 2},
				},
				Members: []*model.UserDepartmentMember{
					{DeptID: "a", UserID: "u1", IsLeader: true, UpdatedAt: 2},
					{DeptID: "b", UserID: "u2", IsLeader: true, SortOrder: 9, UpdatedAt: 2},
					{DeptID: "b", UserID: "u1", SortOrder: 4, UpdatedAt: 2},
				},
			}
			if err = journal.Save(ctx, plan); err != nil {
				t.Fatal(err)
			}
			expectLock := false
			run := func(point string, kill bool) {
				t.Helper()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestOrgWALProcessRecovery$")
				cmd.Env = append(os.Environ(), "COHAVORA_WAL_CHILD_DB="+db.Name(), "COHAVORA_WAL_STOP="+point, fmt.Sprintf("COHAVORA_WAL_EXPECT_LOCK=%t", expectLock))
				start := time.Now()
				if kill {
					pipe, err := cmd.StdoutPipe()
					if err != nil {
						t.Fatal(err)
					}
					cmd.Stderr = os.Stderr
					if err = cmd.Start(); err != nil {
						t.Fatal(err)
					}
					scan := bufio.NewScanner(pipe)
					killed := false
					for scan.Scan() {
						if scan.Text() == "WAL_KILL_READY" {
							killed = cmd.Process.Kill() == nil
							break
						}
					}
					if !killed {
						_ = cmd.Process.Kill()
					}
					err = cmd.Wait()
					if !killed || err == nil {
						t.Fatalf("failed to kill child at %s: %v", point, err)
					}
				} else if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%s: %v %s", point, err, out)
				}
				if realRedis == nil {
					return
				}
				ttl, err := realRedis.PTTL(ctx, rediskeys.OrgWriteLockKey()).Result()
				t.Logf("point=%s killed=%t elapsed=%v lockTTL=%v", point, kill, time.Since(start), ttl)
				if err != nil || (kill && ttl <= 15*time.Second) || (!kill && ttl != -2*time.Nanosecond) {
					t.Fatalf("unexpected lock TTL %v: %v", ttl, err)
				}
				expectLock = kill
			}
			run(stop, true)
			if pending, err := journal.Pending(ctx); err != nil || !reflect.DeepEqual(pending, plan) {
				t.Fatalf("missing or damaged WAL: %v", err)
			}
			if stop == "insert/user_department_member" {
				if rows, err := contacts.ListAllDepartmentMembers(ctx); err != nil || len(rows) != 0 {
					t.Fatalf("expected empty member table: %v", err)
				}
				run(stop, true) // recovery itself can be interrupted again
				setVersion := func(value any) {
					if _, err := db.Collection("org_meta").UpdateByID(ctx, "org_tree_meta", bson.M{"$set": bson.M{"version": value}}); err != nil {
						t.Fatal(err)
					}
				}
				setVersion("unreadable")
				run("blocked", false)
				if pending, err := journal.Pending(ctx); err != nil || !reflect.DeepEqual(pending, plan) {
					t.Fatalf("WAL lost on read failure: %v", err)
				}
				setVersion(1)
			}
			run("resume", false)
			if pending, err := journal.Pending(ctx); err != nil || pending != nil {
				t.Fatalf("WAL not cleared on first successful restart: %v", err)
			}
			run("idle", false)
			var meta struct{ Version int64 }
			if err := db.Collection("org_meta").FindOne(ctx, bson.M{"_id": "org_tree_meta"}).Decode(&meta); err != nil || meta.Version != 2 {
				t.Fatalf("commit marker: version=%d err=%v", meta.Version, err)
			}
			depts, v, err := contacts.ListDepartments(ctx)
			if err != nil || v != 2 || !reflect.DeepEqual(depts, plan.Departments) {
				t.Fatalf("department mismatch: version=%d err=%v", v, err)
			}
			members, err := contacts.ListAllDepartmentMembers(ctx)
			if err != nil || !reflect.DeepEqual(members, plan.Members) {
				t.Fatalf("membership mismatch: count=%d err=%v", len(members), err)
			}
			if pending, err := journal.Pending(ctx); err != nil || pending != nil {
				t.Fatalf("WAL not cleared: %v", err)
			}
		})
	}
}
