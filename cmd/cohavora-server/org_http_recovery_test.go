// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/repo/model"
	mongorepo "github.com/a980374208/cohavora-server/internal/repo/mongo"
	rediskeys "github.com/a980374208/cohavora-server/internal/repo/redis"
	"github.com/a980374208/cohavora-server/internal/repo/store"
	org "github.com/a980374208/cohavora-server/internal/service/org"
)

// Keep the user set stable while changing every sort order and rotating leaders.
func scaleOrg(next bool) (*org.CommitOrgChangesReq, []*model.User) {
	v := int64(1)
	req := &org.CommitOrgChangesReq{ExpectedVersion: &v}
	req.Departments = append(req.Departments, org.OrgDeptPayload{DeptID: "root", Name: "HQ"})
	var users []*model.User
	for d := 0; d < 100; d++ {
		dept := fmt.Sprintf("d%03d", d)
		order := d
		if next {
			order = 100 - d
		}
		req.Departments = append(req.Departments, org.OrgDeptPayload{DeptID: dept, ParentID: "root", Name: dept, SortOrder: int32(order)})
		for i := 0; i < 100; i++ {
			id := fmt.Sprintf("u%05d", d*100+i)
			u := &model.User{UserID: id, Account: id, Nickname: id, PrimaryDeptIDs: []string{dept}}
			users = append(users, u)
			n := i
			if next {
				n = 99 - i
			}
			req.Members = append(req.Members, org.OrgMemberPayload{DeptID: dept, UserID: id, IsLeader: n == 0, SortOrder: int32(n)})
			if i%10 == 0 {
				u.PrimaryDeptIDs = append(u.PrimaryDeptIDs, "root")
				req.Members = append(req.Members, org.OrgMemberPayload{DeptID: "root", UserID: id, SortOrder: int32(d*100 + n)})
			}
		}
	}
	return req, users
}

func scaleCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Opt in only with a dedicated empty Redis and an isolated MongoDB instance.
func TestHTTPOrgCrashRecovery(t *testing.T) {
	if os.Getenv("COHAVORA_HTTP_WAL_SCALE") != "1" {
		t.Skip("set COHAVORA_HTTP_WAL_SCALE=1 for real HTTP crash testing")
	}
	uri, addr := os.Getenv("COHAVORA_TEST_MONGO_URI"), os.Getenv("COHAVORA_WAL_REDIS_ADDR")
	if uri == "" || addr == "" {
		t.Fatal("Mongo and Redis required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()
	r := goredis.NewClient(&goredis.Options{Addr: addr})
	defer r.Close()
	dbName, role := os.Getenv("COHAVORA_SCALE_DB"), os.Getenv("COHAVORA_SCALE_ROLE")
	opts := options.Client().ApplyURI(uri)
	if dbName != "" {
		if !strings.HasPrefix(dbName, "cohavora_test_http_") {
			t.Fatal("invalid test DB")
		}
		left := 2 + rand.Intn(98)
		if staffCase(role) {
			left = 1000 + rand.Intn(8000)
			fmt.Println("employee write trigger", left)
		}
		var earliest time.Time
		var old string
		if role == "recover" {
			left = 1 // Check the first bulk write before sampling every 500 operations.
			key := rediskeys.OrgWriteLockKey()
			var err error
			old, err = r.Get(ctx, key).Result()
			scaleCheck(t, err)
			now := time.Now()
			ttl, err := r.PTTL(ctx, key).Result()
			scaleCheck(t, err)
			earliest = now.Add(ttl - 100*time.Millisecond)
		}
		signalled := false
		opts.SetMonitor(&event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if e.DatabaseName != dbName {
				return
			}
			coll, _ := e.Command.Lookup(e.CommandName).StringValueOK()
			op := e.CommandName + "/" + coll
			if role == "recover" {
				if e.CommandName == "delete" || e.CommandName == "update" || e.CommandName == "insert" {
					// Sample the lease on bulk writes to avoid a Redis round trip per row.
					if coll == "org_employee_record" || coll == "user" {
						left--
						if left > 0 {
							return
						}
						left = 500
					}
					owner, err := r.Get(ctx, rediskeys.OrgWriteLockKey()).Result()
					if err != nil || owner == old || owner == "" || time.Now().Before(earliest) {
						os.Exit(89)
					}
				}
				if op == "delete/org_meta" {
					fmt.Println("WAL_FINISH")
				}
				if op == "delete/user_department_member" {
					fmt.Println("MEMBER_REPLAY")
				}
				return
			}
			if staffCase(role) && op == "update/org_employee_record" && !signalled {
				left--
				if left == 0 {
					signalled = true
					fmt.Println("INJECT")
				}
				return
			}
			if role == "random" && op == "update/org_department" && !signalled {
				signalled = true
				fmt.Println("INJECT")
				return
			}
			if op != role {
				return
			}
			if coll == "org_department" {
				left--
				if left > 0 {
					return
				}
			}
			fmt.Println("INJECT")
			<-ctx.Done()
		}})
	}
	client, err := mongo.Connect(ctx, opts)
	scaleCheck(t, err)
	defer client.Disconnect(context.Background())
	if dbName != "" {
		scaleHTTPChild(t, ctx, client.Database(dbName), r, role)
		return
	}
	n, err := r.DBSize(ctx).Result()
	scaleCheck(t, err)
	if n != 0 {
		t.Fatal("Redis must be empty")
	}
	points := []string{"random", "update/org_department", "insert/user_department_member", "delete/org_meta"}
	if os.Getenv("COHAVORA_WAL_STAFF") == "1" {
		points = []string{"transfer", "hire", "depart"}
	}
	for _, point := range points {
		t.Run(point, func(t *testing.T) {
			db := client.Database(fmt.Sprintf("cohavora_test_http_%d", time.Now().UnixNano()))
			defer func() { scaleCheck(t, db.Drop(ctx)) }()
			c, err := mongorepo.NewContactMongo(db)
			scaleCheck(t, err)
			users, err := mongorepo.NewUserDB(db)
			scaleCheck(t, err)
			initial, rows := staffSnapshot(point, false)
			if staffCase(point) {
				seedStaff(t, ctx, db, c, rows, point)
			}
			scaleCheck(t, users.Create(ctx, rows))
			depts, members, _, err := org.NormalizeOrgSnapshotInput(initial.Departments, initial.Members, 1)
			scaleCheck(t, err)
			for i, d := range depts {
				d.DeptCode = fmt.Sprintf("D%05d", i+1)
			}
			_, err = c.ReplaceOrgSnapshot(ctx, depts, members, 1)
			scaleCheck(t, err)
			child := func(role string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHTTPOrgCrashRecovery$")
				cmd.Env = append(os.Environ(), "COHAVORA_SCALE_DB="+db.Name(), "COHAVORA_SCALE_ROLE="+role, "COHAVORA_SCALE_CASE="+point)
				return cmd
			}
			cmd := child(point)
			pipe, err := cmd.StdoutPipe()
			scaleCheck(t, err)
			cmd.Stderr = os.Stderr
			scaleCheck(t, cmd.Start())
			scan := bufio.NewScanner(pipe)
			killed := false
			for scan.Scan() {
				if scan.Text() == "INJECT" {
					if point == "random" || staffCase(point) {
						delay := time.Duration(rand.Intn(10000)) * time.Microsecond
						time.Sleep(delay)
						t.Logf("unpaused writer kill delay=%s", delay)
					}
					killed = cmd.Process.Kill() == nil
					break
				}
				if !strings.HasPrefix(scan.Text(), "[GIN-debug]") {
					t.Log(scan.Text())
				}
			}
			if !killed {
				_ = cmd.Process.Kill()
			}
			if err := cmd.Wait(); err == nil || !killed {
				t.Fatalf("HTTP writer not killed: %v", err)
			}
			journal := &orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)}
			plan, err := journal.Pending(ctx)
			scaleCheck(t, err)
			if plan == nil || plan.Version <= 1 || !plan.Replace {
				t.Fatal("missing pending replacement")
			}
			ttl, err := r.PTTL(ctx, rediskeys.OrgWriteLockKey()).Result()
			scaleCheck(t, err)
			if ttl < 15*time.Second {
				t.Fatalf("old lease %v", ttl)
			}
			if staffCase(point) {
				if len(plan.Users) != 10000 {
					t.Fatalf("planned %d staff changes", len(plan.Users))
				}
				partial, err := db.Collection("org_employee_record").CountDocuments(ctx, bson.M{"updated_at": bson.M{"$gt": int64(1)}})
				scaleCheck(t, err)
				t.Logf("employee records changed at crash=%d", partial)
				if partial <= 0 || partial >= 10000 {
					t.Fatal("missed partial write")
				}
			}
			before, err := c.ListAllDepartmentMembers(ctx)
			scaleCheck(t, err)
			t.Logf("killed %s rows=%d TTL=%s", point, len(before), ttl)
			type result struct {
				out []byte
				err error
			}
			done := make(chan result, 3)
			for i := 0; i < 3; i++ {
				go func() { out, err := child("recover").CombinedOutput(); done <- result{out, err} }()
			}
			finishes, replays := 0, 0
			for i := 0; i < 3; i++ {
				res := <-done
				if res.err != nil {
					t.Errorf("restart: %v %s", res.err, res.out)
				}
				finishes += strings.Count(string(res.out), "WAL_FINISH")
				replays += strings.Count(string(res.out), "MEMBER_REPLAY")
			}
			wantReplay := 1
			if point == "delete/org_meta" {
				wantReplay = 0
			}
			if finishes != 1 || replays != wantReplay {
				t.Fatalf("finish=%d replays=%d", finishes, replays)
			}
			pending, err := journal.Pending(ctx)
			scaleCheck(t, err)
			locks, err := r.Exists(ctx, rediskeys.OrgWriteLockKey()).Result()
			scaleCheck(t, err)
			if pending != nil || locks != 0 {
				t.Fatal("WAL or lock still present")
			}
			var meta struct{ Version int64 }
			scaleCheck(t, db.Collection("org_meta").FindOne(ctx, bson.M{"_id": "org_tree_meta"}).Decode(&meta))
			if meta.Version != plan.Version {
				t.Fatal("wrong commit marker")
			}
			want, targetRows := staffSnapshot(point, true)
			got, v, err := c.ListDepartments(ctx)
			scaleCheck(t, err)
			if v != plan.Version || len(got) != len(want.Departments) {
				t.Fatal("department version/count mismatch")
			}
			byID := map[string]model.OrgDepartment{}
			for i, d := range want.Departments {
				path := "/"
				if i > 0 {
					path = "/root/"
				}
				byID[d.DeptID] = model.OrgDepartment{DeptID: d.DeptID, DeptCode: fmt.Sprintf("D%05d", i+1), Name: d.Name, ParentID: d.ParentID, AncestorPath: path, SortOrder: d.SortOrder, UpdatedAt: v, Version: v}
			}
			for _, d := range got {
				if *d != byID[d.DeptID] {
					t.Fatalf("department mismatch %v", d)
				}
				delete(byID, d.DeptID)
			}
			edges := map[[2]string]model.UserDepartmentMember{}
			for _, m := range want.Members {
				edges[[2]string{m.DeptID, m.UserID}] = model.UserDepartmentMember{DeptID: m.DeptID, UserID: m.UserID, SortOrder: m.SortOrder, IsLeader: m.IsLeader, UpdatedAt: v}
			}
			actual, err := c.ListAllDepartmentMembers(ctx)
			scaleCheck(t, err)
			for _, m := range actual {
				k := [2]string{m.DeptID, m.UserID}
				if *m != edges[k] {
					t.Fatalf("duplicate or mismatched edge %v", m)
				}
				delete(edges, k)
			}
			if len(edges) != 0 || len(byID) != 0 {
				t.Fatal("missing rows")
			}
			ids := make([]string, len(rows))
			expected := map[string][]string{}
			for i, u := range rows {
				ids[i] = u.UserID
				expected[u.UserID] = targetRows[i].PrimaryDeptIDs
			}
			found, err := store.NewUserStore(users, nil, nil, nil).FindByUserIDs(ctx, ids)
			scaleCheck(t, err)
			for _, u := range found {
				if ids, ok := expected[u.UserID]; !ok || !slices.Equal(ids, u.PrimaryDeptIDs) {
					t.Fatal("profile mismatch")
				}
				delete(expected, u.UserID)
			}
			if len(expected) != 0 {
				t.Fatal("missing users")
			}
			if staffCase(point) {
				operator, err := users.TakeByAccount(ctx, "alice")
				scaleCheck(t, err)
				if operator == nil || operator.UserID == "" {
					t.Fatal("missing operator")
				}
				verifyStaff(t, ctx, c, point, found, plan, operator.UserID)
			}
			t.Logf("3 restarts, finishes=%d replays=%d users=%d edges=%d departments=%d", finishes, replays, len(found), len(actual), len(got))
		})
	}
}

func scaleHTTPChild(t *testing.T, ctx context.Context, db *mongo.Database, r *goredis.Client, role string) {
	contacts, err := mongorepo.NewContactMongo(db)
	scaleCheck(t, err)
	users, err := mongorepo.NewUserDB(db)
	scaleCheck(t, err)
	rtc := newMemMeetingRTC()
	var target int64
	if role == "recover" {
		pending, err := (&orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)}).Pending(ctx)
		scaleCheck(t, err)
		if pending == nil {
			t.Fatal("missing WAL on startup")
		}
		target = pending.Version
		ttl, err := r.PTTL(ctx, rediskeys.OrgWriteLockKey()).Result()
		scaleCheck(t, err)
		if ttl < 15*time.Second {
			t.Fatalf("missed concurrent startup %v", ttl)
		}
	}
	rt, err := BuildRuntimeWithDeps(ctx, wiringRuntimeConfig(t), "all", nil, nil, RuntimeDeps{
		Users: store.NewUserStore(users, nil, nil, nil), Meetings: newMemMeetingStore(), Contacts: contacts,
		PushTokens: &memPushTokenDB{}, Sessions: newMemSessionStore(), OrgPages: &memOrgPageStore{},
		OrgJournal: &orgJournalAdapter{db: mongorepo.NewOrgJournalDB(db)}, RedisRaw: r, RTC: rtc, Admission: rtc, SkipMongoConnect: true, SkipRedisConnect: true})
	scaleCheck(t, err)
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rt.Start(run) }()
	select {
	case <-rt.Ready():
	case err := <-done:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if role == "recover" {
		pending, err := mongorepo.NewOrgJournalDB(db).LoadPendingOrgWrite(ctx)
		scaleCheck(t, err)
		var meta struct{ Version int64 }
		scaleCheck(t, db.Collection("org_meta").FindOne(ctx, bson.M{"_id": "org_tree_meta"}).Decode(&meta))
		count, err := db.Collection("user_department_member").CountDocuments(ctx, bson.M{"updated_at": target})
		scaleCheck(t, err)
		expectedSnapshot, _ := staffSnapshot(os.Getenv("COHAVORA_SCALE_CASE"), true)
		if pending != nil || meta.Version != target || count != int64(len(expectedSnapshot.Members)) {
			t.Fatalf("premature ready version=%d members=%d", meta.Version, count)
		}
		cancel()
		scaleCheck(t, <-done)
		return
	}
	base := "http://" + rt.AdminAddr()
	client := &http.Client{Timeout: 120 * time.Second}
	post := func(path string, body any, headers map[string]string) json.RawMessage {
		resp, raw := httpDoJSON(t, client, "POST", base+path, body, headers)
		var env testEnvelope
		scaleCheck(t, json.Unmarshal(raw, &env))
		if resp.StatusCode != 200 || env.ErrCode != 0 {
			t.Fatalf("%s status=%d code=%d msg=%s", path, resp.StatusCode, env.ErrCode, env.ErrMsg)
		}
		return env.Data
	}
	login := map[string]string{"account": "alice", "password": "secret-password-1"}
	post("/admin/user/register", map[string]string{"account": "alice", "password": login["password"], "nickname": "Alice"}, nil)
	var token dto.AdminLoginResp
	scaleCheck(t, json.Unmarshal(post("/admin/login", login, nil), &token))
	req, _ := staffSnapshot(role, true)
	post("/admin/org/commit", req, map[string]string{"token": token.AdminToken})
	t.Fatal("request finished without injection")
}

func staffCase(point string) bool { return point == "transfer" || point == "hire" || point == "depart" }

func staffSnapshot(point string, next bool) (*org.CommitOrgChangesReq, []*model.User) {
	req, rows := scaleOrg(next)
	if !staffCase(point) {
		return req, rows
	}
	if point == "transfer" && next {
		moved := map[string]string{}
		for i, u := range rows {
			dest := fmt.Sprintf("d%03d", (i/100+1)%100)
			u.PrimaryDeptIDs[0] = dest
			moved[u.UserID] = dest
		}
		for i, m := range req.Members {
			if m.DeptID != "root" {
				req.Members[i].DeptID = moved[m.UserID]
			}
		}
	}
	if point == "hire" && !next || point == "depart" && next {
		req.Members = []org.OrgMemberPayload{}
		req.RemovalReasons = map[string]string{}
		for _, u := range rows {
			u.PrimaryDeptIDs = nil
			if next {
				req.RemovalReasons[u.UserID] = "departure-" + u.UserID
			}
		}
	}
	for i, u := range rows {
		u.JobTitle = "engineer"
		if point != "hire" || next {
			u.EmployeeNo = fmt.Sprintf("E%05d", i+1)
		}
	}
	return req, rows
}

func staffNames(ids []string) []string {
	names := slices.Clone(ids)
	for i, id := range names {
		if id == "root" {
			names[i] = "HQ"
		}
	}
	return names
}

func seedStaff(t *testing.T, ctx context.Context, db *mongo.Database, c *mongorepo.ContactMongo, rows []*model.User, point string) {
	code, err := c.EnsureOrgCode(ctx)
	scaleCheck(t, err)
	if point == "hire" {
		return
	}
	docs := make([]any, 0, len(rows))
	for _, u := range rows {
		docs = append(docs, model.OrgEmployeeRecord{RecordID: "original-" + u.UserID, OrgCode: code, EmployeeNo: u.EmployeeNo, UserID: u.UserID, Account: u.Account, Nickname: u.Nickname, JobTitle: u.JobTitle, DeptNames: staffNames(u.PrimaryDeptIDs), Status: model.OrgEmployeeStatusActive, JoinedAt: 1, UpdatedAt: 1})
	}
	_, err = db.Collection("org_employee_record").InsertMany(ctx, docs)
	scaleCheck(t, err)
	_, err = db.Collection("org_meta").InsertOne(ctx, bson.M{"_id": "emp_no_seq", "seq": len(rows)})
	scaleCheck(t, err)
}

func verifyStaff(t *testing.T, ctx context.Context, c *mongorepo.ContactMongo, point string, found []*model.User, plan *org.OrgWritePlan, operatorID string) {
	code, err := c.GetOrgCode(ctx)
	scaleCheck(t, err)
	records, err := c.ListAllEmployeeRecords(ctx)
	scaleCheck(t, err)
	if code == "" || len(records) != 10000 {
		t.Fatalf("employee count=%d", len(records))
	}
	_, target := staffSnapshot(point, true)
	_, original := staffSnapshot(point, false)
	profiles := map[string]*model.User{}
	for _, u := range found {
		profiles[u.UserID] = u
	}
	history := map[string]*model.OrgEmployeeRecord{}
	seen := map[string]bool{}
	for _, r := range records {
		if history[r.UserID] != nil || r.RecordID == "" || seen[r.RecordID] {
			t.Fatal("duplicate employee history")
		}
		seen[r.RecordID] = true
		history[r.UserID] = r
	}
	writes := map[string]org.OrgUserWrite{}
	for _, w := range plan.Users {
		writes[w.UserID] = w
	}
	for i, u := range target {
		got, r, w := profiles[u.UserID], history[u.UserID], writes[u.UserID]
		names := staffNames(u.PrimaryDeptIDs)
		if got == nil || got.EmployeeNo != u.EmployeeNo || got.Account != u.Account || got.Nickname != u.Nickname || got.JobTitle != u.JobTitle || !reflect.DeepEqual(got.SearchTokens, model.BuildSearchTokens(u, names...)) {
			t.Fatalf("profile mismatch %s", u.UserID)
		}
		if r == nil || r.OrgCode != code || r.EmployeeNo != got.EmployeeNo || r.Account != got.Account || r.Nickname != got.Nickname || r.JobTitle != got.JobTitle || r.UpdatedAt <= 1 {
			t.Fatalf("employee identity mismatch %s", u.UserID)
		}
		if point == "hire" {
			if w.Create == nil || w.Create.RecordID != r.RecordID || w.Create.JoinedAt != r.JoinedAt || r.JoinedAt <= 1 {
				t.Fatalf("new record mismatch %s", u.UserID)
			}
		} else if r.RecordID != "original-"+u.UserID || r.JoinedAt != 1 {
			t.Fatalf("changed original employment %s", u.UserID)
		}
		if point == "depart" {
			names = staffNames(original[i].PrimaryDeptIDs)
			if w.Remove == nil || r.Status != model.OrgEmployeeStatusRemoved || r.RemovedAt <= 1 || r.RemovedAt != w.Remove.RemovedAt || r.RemovedReason != "departure-"+u.UserID || r.RemovedByAccount != "alice" || r.RemovedByUserID != operatorID {
				t.Fatalf("archive mismatch %s", u.UserID)
			}
		} else if r.Status != model.OrgEmployeeStatusActive || r.RemovedAt != 0 {
			t.Fatalf("inactive employee %s", u.UserID)
		}
		if !slices.Equal(names, r.DeptNames) {
			t.Fatalf("department names mismatch %s", u.UserID)
		}
	}
	t.Logf("%s verified %d profiles and %d employment records", point, len(found), len(records))
}
