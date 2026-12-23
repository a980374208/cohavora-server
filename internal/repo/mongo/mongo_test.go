// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	"github.com/a980374208/cohavora-server/internal/config"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

func indexKeySignature(keys any) string {
	doc, ok := keys.(bson.D)
	if !ok {
		return fmt.Sprintf("%v", keys)
	}
	parts := make([]string, 0, len(doc))
	for _, elem := range doc {
		parts = append(parts, fmt.Sprintf("%s:%v", elem.Key, elem.Value))
	}
	return strings.Join(parts, ",")
}

func TestMongoIndexSpecifications(t *testing.T) {
	userIdx := UserIndexes()
	if len(userIdx) != 6 {
		t.Fatalf("UserIndexes len = %d, want 6", len(userIdx))
	}
	wantUserKeys := []string{
		"user_id:1",
		"account:1",
		"search_tokens:1,status:1",
		"primary_dept_ids:1,status:1",
		"employee_no:1",
		"email:1",
	}
	for i, want := range wantUserKeys {
		if got := indexKeySignature(userIdx[i].Keys); got != want {
			t.Fatalf("user index[%d] keys = %q, want %q", i, got, want)
		}
	}
	if userIdx[0].Options == nil || userIdx[0].Options.Unique == nil || !*userIdx[0].Options.Unique {
		t.Fatal("user_id index must be unique")
	}
	if userIdx[1].Options == nil || userIdx[1].Options.Unique == nil || !*userIdx[1].Options.Unique || userIdx[1].Options.PartialFilterExpression == nil {
		t.Fatal("account index must be unique with partialFilterExpression")
	}
	if userIdx[4].Options == nil || userIdx[4].Options.PartialFilterExpression == nil {
		t.Fatal("employee_no index must have partialFilterExpression")
	}
	if userIdx[5].Options == nil || userIdx[5].Options.PartialFilterExpression == nil {
		t.Fatal("email index must have partialFilterExpression")
	}

	meetIdx := MeetingIndexes()
	if len(meetIdx) != 4 {
		t.Fatalf("MeetingIndexes len = %d, want 4", len(meetIdx))
	}
	wantMeetKeys := []string{
		"meeting_id:1",
		"creator_user_id:1,status:1",
		"invitee_user_ids:1,status:1,scheduled_time:1",
		"status:1,scheduled_time:1",
	}
	for i, want := range wantMeetKeys {
		if got := indexKeySignature(meetIdx[i].Keys); got != want {
			t.Fatalf("meeting index[%d] keys = %q, want %q", i, got, want)
		}
	}
	if meetIdx[0].Options == nil || meetIdx[0].Options.Unique == nil || !*meetIdx[0].Options.Unique {
		t.Fatal("meeting_id index must be unique")
	}

	sessIdx := SessionIndexes()
	if len(sessIdx) != 6 {
		t.Fatalf("SessionIndexes len = %d, want 6", len(sessIdx))
	}
	if sessIdx[5].Options == nil || sessIdx[5].Options.ExpireAfterSeconds == nil || *sessIdx[5].Options.ExpireAfterSeconds != 604800 {
		t.Fatalf("user_sessions TTL = %v, want 604800", sessIdx[5].Options)
	}

	pushIdx := PushTokenIndexes()
	if len(pushIdx) != 3 {
		t.Fatalf("PushTokenIndexes len = %d, want 3", len(pushIdx))
	}
	if pushIdx[0].Options == nil || pushIdx[0].Options.Unique == nil || !*pushIdx[0].Options.Unique {
		t.Fatal("push device_id+provider index must be unique")
	}

	if len(OrgDepartmentIndexes()) != 3 ||
		len(UserDepartmentMemberIndexes()) != 2 ||
		len(ContactRelationIndexes()) != 3 ||
		len(ContactGroupIndexes()) != 2 ||
		len(ContactRequestIndexes()) != 5 ||
		len(OrgEmployeeRecordIndexes()) != 4 {
		t.Fatal("unexpected organization/contact index count")
	}
}

func TestTxRunnerFallbackAndErrorDetection(t *testing.T) {
	runner := NewTxRunner(nil)
	if err := runner.Transaction(context.Background(), nil); err != nil {
		t.Fatalf("nil fn returned err: %v", err)
	}

	called := false
	wantErr := errors.New("app validation error")
	err := runner.Transaction(context.Background(), func(ctx context.Context) error {
		called = true
		if ctx == nil {
			t.Fatal("expected non-nil ctx")
		}
		return wantErr
	})
	if !called || !errors.Is(err, wantErr) {
		t.Fatalf("got (called=%v, err=%v), want (true, %v)", called, err, wantErr)
	}

	// Standalone MongoDB error code 20 and message detection.
	standaloneCmdErr := mongo.CommandError{
		Code:    20,
		Name:    "IllegalOperation",
		Message: "Transaction numbers are only allowed on a replica set member or mongos",
	}
	if !isTransactionUnsupportedErr(standaloneCmdErr) {
		t.Fatal("expected CommandError 20 standalone message to be detected as tx-unsupported")
	}
	if isTransactionUnsupportedErr(errors.New("network timeout")) {
		t.Fatal("unrelated error must not be treated as tx-unsupported")
	}
	if isTransactionUnsupportedErr(mongo.CommandError{Code: 20, Message: "some unrelated illegal op"}) {
		t.Fatal("unrelated IllegalOperation must not be treated as tx-unsupported")
	}
}

func TestPrefixSearchFilterEscapingAndScoping(t *testing.T) {
	// Empty non-nil restrictUserIDs must short-circuit to empty result.
	if _, empty := buildPrefixSearchFilter("alice", "", []string{}); !empty {
		t.Fatal("expected empty=true for non-nil empty restrictUserIDs")
	}

	// Regex meta-characters must be escaped via regexp.QuoteMeta and lowercased.
	rawKW := "  Alice.(Test)+[1]?^$  "
	filter, empty := buildPrefixSearchFilter(rawKW, "dept_01", []string{"00000001", "00000001", "00000002"})
	if empty {
		t.Fatal("expected empty=false")
	}
	if filter["status"] != model.UserStatusActive {
		t.Fatalf("status filter = %v, want %d", filter["status"], model.UserStatusActive)
	}
	if filter["primary_dept_ids"] != "dept_01" {
		t.Fatalf("dept filter = %v, want dept_01", filter["primary_dept_ids"])
	}
	re, ok := filter["search_tokens"].(primitive.Regex)
	if !ok {
		t.Fatalf("search_tokens filter type = %T, want primitive.Regex", filter["search_tokens"])
	}
	wantPattern := "^" + regexp.QuoteMeta(strings.ToLower(strings.TrimSpace(rawKW)))
	if re.Pattern != wantPattern {
		t.Fatalf("regex pattern = %q, want %q", re.Pattern, wantPattern)
	}
	compiled := regexp.MustCompile(re.Pattern)
	if !compiled.MatchString("alice.(test)+[1]?^$suffix") || compiled.MatchString("aliceX(test)") {
		t.Fatalf("escaped regex %q failed literal matching semantics", re.Pattern)
	}

	uidFilter, ok := filter["user_id"].(bson.M)
	if !ok {
		t.Fatalf("expected user_id $in filter, got %T", filter["user_id"])
	}
	inList, _ := uidFilter["$in"].([]string)
	if !slices.Equal(inList, []string{"00000001", "00000002"}) {
		t.Fatalf("deduplicated restrictUserIDs = %v", inList)
	}
}

func TestUserIDParsingAndLegacyTokenFilter(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		ok   bool
	}{
		{"00000001", 1, true},
		{"10005", 10005, true},
		{"00000042", 42, true},
		{"", 0, false},
		{"alice", 0, false},
		{"-1", 0, false},
		{"100a", 0, false},
	}
	for _, tc := range cases {
		got, ok := parseNumericUserID(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("parseNumericUserID(%q) = (%d, %v), want (%d, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
	if got := formatUserIDSeq(10006); got != "00010006" {
		t.Fatalf("formatUserIDSeq(10006) = %q, want 00010006", got)
	}

	legacyFilter := LegacySearchTokenFilter()
	if _, hasExpr := legacyFilter["$expr"]; !hasExpr {
		t.Fatalf("LegacySearchTokenFilter missing $expr: %+v", legacyFilter)
	}

	listFilter := buildListAllFilter("user.1*")
	orClauses, ok := listFilter["$or"].([]bson.M)
	if !ok || len(orClauses) != 5 {
		t.Fatalf("unexpected ListAll $or clauses: %+v", listFilter)
	}
}

func TestMapMongoErrAndOrgPageHelpers(t *testing.T) {
	if err := mapMongoErr(mongo.ErrNoDocuments, "missing item"); !errors.Is(err, errs.ErrRecordNotFound) {
		t.Fatalf("ErrNoDocuments mapped to %v, want ErrRecordNotFound", err)
	}
	dupErr := mongo.WriteException{
		WriteErrors: []mongo.WriteError{{Code: 11000, Message: "E11000 duplicate key error"}},
	}
	if err := mapMongoErr(dupErr, ""); !errors.Is(err, errs.ErrDuplicateKey) {
		t.Fatalf("duplicate key mapped to %v, want ErrDuplicateKey", err)
	}

	if got := orgPageNumber(0, 0); got != 1 {
		t.Fatalf("orgPageNumber(0, 0) = %d, want 1", got)
	}
	if got := orgPageNumber(5, 250); got != 3 {
		t.Fatalf("orgPageNumber(5, 250) = %d, want 3", got)
	}
	if got := orgPageNumber(2, 250); got != 2 {
		t.Fatalf("orgPageNumber(2, 250) = %d, want 2", got)
	}

	merged := mergeUserIDSet([]any{"u1", "u2"}, []string{"u3"}, []string{"u2"})
	slices.Sort(merged)
	if !slices.Equal(merged, []string{"u1", "u3"}) {
		t.Fatalf("mergeUserIDSet = %v, want [u1 u3]", merged)
	}

	userFilter := buildOrgUserPageFilter(OrgUserPageQuery{
		Scope:       "department",
		Department:  "dept_a",
		Search:      "eng+1",
		DraftTitles: map[string]string{"u1": "Senior Eng+1"},
	}, []string{"u1", "u2"}, true, nil)
	if _, hasOr := userFilter["$or"]; !hasOr {
		t.Fatalf("expected $or in userFilter: %+v", userFilter)
	}

	empFilter := buildOrgEmployeeRecordFilter(OrgEmployeeRecordQuery{
		UserID: "00000001",
		Status: "removed",
		Search: "E0001",
	})
	if empFilter["status"] != model.OrgEmployeeStatusRemoved || empFilter["user_id"] != "00000001" {
		t.Fatalf("unexpected empFilter: %+v", empFilter)
	}

	if deterministicDeptID("", "研发部") != deterministicDeptID("", " 研发部 ") {
		t.Fatal("deterministicDeptID should normalize outer whitespace")
	}
}

func TestPendingOrgWriteBSONLayout(t *testing.T) {
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(`{"Version":123}`))
	_ = zw.Close()

	in := PendingOrgWrite{
		ID:   OrgWriteJournalDocID,
		Key:  "req-hash-1",
		Plan: gz.Bytes(),
	}
	raw, err := bson.Marshal(in)
	if err != nil {
		t.Fatalf("bson.Marshal PendingOrgWrite: %v", err)
	}
	var doc bson.M
	if err := bson.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("bson.Unmarshal PendingOrgWrite: %v", err)
	}
	if doc["_id"] != "pending_org_write" || doc["key"] != "req-hash-1" {
		t.Fatalf("unexpected PendingOrgWrite BSON keys: %+v", doc)
	}
	var decoded PendingOrgWrite
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal back to struct: %v", err)
	}
	if decoded.ID != OrgWriteJournalDocID || decoded.Key != "req-hash-1" || !bytes.Equal(decoded.Plan, gz.Bytes()) {
		t.Fatalf("PendingOrgWrite roundtrip mismatch: %+v", decoded)
	}
}

func TestMongoIntegration(t *testing.T) {
	uri := strings.TrimSpace(os.Getenv("COHAVORA_TEST_MONGO_URI"))
	if uri == "" {
		t.Skip("COHAVORA_TEST_MONGO_URI is not set; skipping MongoDB integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("cohavora_test_%d", time.Now().UnixNano())
	client, err := NewClient(ctx, config.MongoConfig{
		URI:      uri,
		Database: dbName,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_ = client.Database().Drop(dropCtx)
		_ = client.Close(dropCtx)
	}()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	userDB, err := NewUserDB(client.Database())
	if err != nil {
		t.Fatalf("NewUserDB failed: %v", err)
	}
	meetingDB, err := NewMeetingDB(client.Database())
	if err != nil {
		t.Fatalf("NewMeetingDB failed: %v", err)
	}
	sessionDB, err := NewSessionDB(client.Database())
	if err != nil {
		t.Fatalf("NewSessionDB failed: %v", err)
	}
	pushDB, err := NewPushTokenDB(client.Database())
	if err != nil {
		t.Fatalf("NewPushTokenDB failed: %v", err)
	}
	contactDB, err := NewContactMongo(client.Database())
	if err != nil {
		t.Fatalf("NewContactMongo failed: %v", err)
	}

	// Seed legacy user 10005 and verify NextUserID advances to 00010006 without adding user_id to search_tokens.
	if err := userDB.Create(ctx, []*model.User{{
		UserID:   "10005",
		Account:  "alice",
		Nickname: "张三",
		Status:   model.UserStatusActive,
	}}); err != nil {
		t.Fatalf("UserDB.Create failed: %v", err)
	}
	nextID, err := userDB.NextUserID(ctx)
	if err != nil {
		t.Fatalf("NextUserID failed: %v", err)
	}
	if nextID != "00010006" {
		t.Fatalf("NextUserID = %q, want 00010006", nextID)
	}

	gotUser, err := userDB.TakeByExactIdentifier(ctx, "alice")
	if err != nil {
		t.Fatalf("TakeByExactIdentifier failed: %v", err)
	}
	if slices.Contains(gotUser.SearchTokens, "10005") {
		t.Fatalf("user_id leaked into search_tokens: %v", gotUser.SearchTokens)
	}

	if err := userDB.Create(ctx, []*model.User{{UserID: "10005", Account: "dup"}}); !errors.Is(err, errs.ErrDuplicateKey) {
		t.Fatalf("expected ErrDuplicateKey, got %v", err)
	}

	txRunner := NewTxRunner(client)
	if err := txRunner.Transaction(ctx, func(txCtx context.Context) error {
		_, err := userDB.IncrementAuthEpoch(txCtx, "10005")
		return err
	}); err != nil {
		t.Fatalf("TxRunner.Transaction failed: %v", err)
	}

	if err := meetingDB.Create(ctx, []*model.MeetingInfo{{
		MeetingID:     "000000001",
		Title:         "Standup",
		CreatorUserID: "10005",
		Status:        model.MeetingStatusScheduled,
	}}); err != nil {
		t.Fatalf("MeetingDB.Create failed: %v", err)
	}
	if _, err := meetingDB.TakeCatalog(ctx, "000000001"); err != nil {
		t.Fatalf("MeetingDB.TakeCatalog failed: %v", err)
	}

	_ = sessionDB
	_ = pushDB
	journal := contactDB.EnsureOrgJournal()
	if err := journal.SavePendingOrgWrite(ctx, "k1", []byte("gz")); err != nil {
		t.Fatalf("SavePendingOrgWrite failed: %v", err)
	}
	pending, err := journal.LoadPendingOrgWrite(ctx)
	if err != nil || pending == nil || pending.Key != "k1" {
		t.Fatalf("LoadPendingOrgWrite = (%+v, %v)", pending, err)
	}
	if err := journal.DeletePendingOrgWrite(ctx, "k1"); err != nil {
		t.Fatalf("DeletePendingOrgWrite failed: %v", err)
	}
	reader := NewOrgPageReader(client.Database())
	if _, err := reader.GetOrgOverview(ctx); err != nil {
		t.Fatalf("GetOrgOverview failed: %v", err)
	}
}

func TestStrictTxRunnerAndOrgFenceCASWithMockMongo(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("standalone_fails_closed_without_downgrade", func(mt *mtest.T) {
		client := &Client{client: mt.Client, database: mt.DB}
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "maxWireVersion", Value: int32(17)},
		))
		if err := RequireTransactions(context.Background(), client); !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("RequireTransactions standalone = %v, want ErrTransactionsUnsupported", err)
		}

		runner := NewTxRunner(client).(interface {
			TransactionStrict(context.Context, func(context.Context) error) error
			ReadSnapshot(context.Context, func(context.Context) error) error
		})
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "maxWireVersion", Value: int32(17)},
		))
		called := false
		err := runner.TransactionStrict(context.Background(), func(context.Context) error {
			called = true
			return nil
		})
		if called || !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("TransactionStrict standalone = (called=%v, err=%v), want (false, ErrTransactionsUnsupported)", called, err)
		}
		err = runner.ReadSnapshot(context.Background(), func(context.Context) error {
			called = true
			return nil
		})
		if called || !errors.Is(err, ErrTransactionsUnsupported) {
			t.Fatalf("ReadSnapshot standalone = (called=%v, err=%v), want (false, ErrTransactionsUnsupported)", called, err)
		}
	})

	mt.Run("replica_set_probe_succeeds", func(mt *mtest.T) {
		client := &Client{client: mt.Client, database: mt.DB}
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "isWritablePrimary", Value: true},
			bson.E{Key: "setName", Value: "rs0"},
		))
		if err := RequireTransactions(context.Background(), client); err != nil {
			t.Fatalf("RequireTransactions RS = %v, want nil", err)
		}
	})

	mt.Run("claim_org_write_fence_cas_and_supersede", func(mt *mtest.T) {
		cm := newContactCollections(mt.DB)
		ctx := context.Background()

		// 1. Version mismatch returns ErrOrgWriteSuperseded.
		mt.AddMockResponses(mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
			{Key: "_id", Value: orgTreeMetaDocID},
			{Key: "version", Value: int64(11)},
			{Key: "write_epoch", Value: int64(4)},
		}))
		if _, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12); !errors.Is(err, repo.ErrOrgWriteSuperseded) {
			t.Fatalf("expected ErrOrgWriteSuperseded on stale version, got %v", err)
		}

		// 2. MatchedCount == 0 on CAS update returns ErrOrgWriteSuperseded.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: orgTreeMetaDocID},
				{Key: "version", Value: int64(10)},
				{Key: "write_epoch", Value: int64(3)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(0)}, bson.E{Key: "nModified", Value: int32(0)}),
		)
		if _, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12); !errors.Is(err, repo.ErrOrgWriteSuperseded) {
			t.Fatalf("expected ErrOrgWriteSuperseded on CAS miss, got %v", err)
		}

		// 3. Matching version/epoch advances version and write_epoch.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_meta", mtest.FirstBatch, bson.D{
				{Key: "_id", Value: orgTreeMetaDocID},
				{Key: "version", Value: int64(10)},
				{Key: "write_epoch", Value: int64(3)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}, bson.E{Key: "nModified", Value: int32(1)}),
		)
		ver, err := cm.ClaimOrgWriteFence(ctx, 10, true, 12)
		if err != nil || ver != 12 {
			t.Fatalf("ClaimOrgWriteFence = (%d, %v), want (12, nil)", ver, err)
		}
		updateEvt := mt.GetStartedEvent()
		// Pop FindOne -> inspect UpdateOne.
		for updateEvt != nil && updateEvt.CommandName != "update" {
			updateEvt = mt.GetStartedEvent()
		}
		if updateEvt == nil {
			t.Fatal("expected update command for ClaimOrgWriteFence")
		}
		rawCmd := updateEvt.Command.String()
		if !strings.Contains(rawCmd, "write_epoch") || !strings.Contains(rawCmd, "$inc") {
			t.Fatalf("expected write_epoch CAS and $inc in update command, got %s", rawCmd)
		}
	})

	mt.Run("replace_org_snapshot_fenced_diffs_only_changes", func(mt *mtest.T) {
		cm := newContactCollections(mt.DB)
		ctx := context.Background()

		// Identical departments and members -> zero BulkWrite commands issued.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_department", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "dept_code", Value: "D00001"},
				{Key: "name", Value: "Eng"},
				{Key: "ancestor_path", Value: "/"},
			}),
			mtest.CreateCursorResponse(0, "test.user_department_member", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "user_id", Value: "u1"},
				{Key: "is_leader", Value: true},
				{Key: "sort_order", Value: int32(0)},
			}),
		)
		err := cm.ReplaceOrgSnapshotFenced(ctx,
			[]*model.OrgDepartment{{DeptID: "d1", DeptCode: "D00001", Name: "Eng", AncestorPath: "/"}},
			[]*model.UserDepartmentMember{{DeptID: "d1", UserID: "u1", IsLeader: true, SortOrder: 0}},
			20,
		)
		if err != nil {
			t.Fatalf("ReplaceOrgSnapshotFenced unchanged failed: %v", err)
		}
		for evt := mt.GetStartedEvent(); evt != nil; evt = mt.GetStartedEvent() {
			if evt.CommandName == "update" || evt.CommandName == "delete" || evt.CommandName == "insert" {
				t.Fatalf("expected zero write commands for unchanged snapshot, got %s", evt.CommandName)
			}
		}

		// Member change (u1 removed, u2 added) -> emits 1 update and 1 delete on memberColl, 0 writes on deptColl.
		mt.AddMockResponses(
			mtest.CreateCursorResponse(0, "test.org_department", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "dept_code", Value: "D00001"},
				{Key: "name", Value: "Eng"},
				{Key: "ancestor_path", Value: "/"},
			}),
			mtest.CreateCursorResponse(0, "test.user_department_member", mtest.FirstBatch, bson.D{
				{Key: "dept_id", Value: "d1"},
				{Key: "user_id", Value: "u1"},
				{Key: "is_leader", Value: true},
				{Key: "sort_order", Value: int32(0)},
			}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}, bson.E{Key: "nModified", Value: int32(1)}),
			mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
		)
		err = cm.ReplaceOrgSnapshotFenced(ctx,
			[]*model.OrgDepartment{{DeptID: "d1", DeptCode: "D00001", Name: "Eng", AncestorPath: "/"}},
			[]*model.UserDepartmentMember{{DeptID: "d1", UserID: "u2", IsLeader: false, SortOrder: 1}},
			21,
		)
		if err != nil {
			t.Fatalf("ReplaceOrgSnapshotFenced diff failed: %v", err)
		}
	})
}
