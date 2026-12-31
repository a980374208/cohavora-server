// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	orgDeptCollectionName      = "org_department"
	deptMemberCollectionName   = "user_department_member"
	orgMetaCollectionName      = "org_meta"
	empRecordCollectionName    = "org_employee_record"
	contactRelCollectionName   = "contact_relation"
	contactGroupCollectionName = "contact_group"
	contactReqCollectionName   = "contact_request"

	orgTreeMetaDocID     = "org_tree_meta"
	orgSettingsMetaDocID = "org_settings_meta"
	orgCodeMetaDocID     = "org_code_meta"
	orgCodeSeqDocID      = "org_code_seq"
	deptCodeSeqDocID     = "dept_code_seq"
	empNoSeqDocID        = "emp_no_seq"

	// OrgWriteJournalDocID is the singleton document ID in `org_meta` storing pending WAL org writes.
	OrgWriteJournalDocID = "pending_org_write"
)

// PendingOrgWrite represents the WAL journal document stored in `org_meta` (`_id: "pending_org_write"`).
type PendingOrgWrite struct {
	ID   string `bson:"_id"`
	Key  string `bson:"key"`
	Plan []byte `bson:"plan"`
}

// OrgJournalDB manages crash-recovery WAL entries in `org_meta` for standalone MongoDB deployments.
type OrgJournalDB struct {
	metaColl *mongo.Collection
}

// NewOrgJournalDB returns an OrgJournalDB bound to db's `org_meta` collection.
func NewOrgJournalDB(db *mongo.Database) *OrgJournalDB {
	if db == nil {
		return &OrgJournalDB{}
	}
	return &OrgJournalDB{metaColl: db.Collection(orgMetaCollectionName)}
}

// LoadPendingOrgWrite returns the pending WAL entry if present, or (nil, nil) if none exists.
func (j *OrgJournalDB) LoadPendingOrgWrite(ctx context.Context) (*PendingOrgWrite, error) {
	if j == nil || j.metaColl == nil {
		return nil, nil
	}
	var doc PendingOrgWrite
	err := j.metaColl.FindOne(ctx, bson.M{"_id": OrgWriteJournalDocID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, errs.Wrap(err)
	}
	return &doc, nil
}

// SavePendingOrgWrite persists a new WAL entry under `_id: "pending_org_write"`.
func (j *OrgJournalDB) SavePendingOrgWrite(ctx context.Context, key string, plan []byte) error {
	if j == nil || j.metaColl == nil {
		return errs.ErrInternalServer.WrapMsg("organization journal unavailable")
	}
	_, err := j.metaColl.InsertOne(ctx, PendingOrgWrite{
		ID:   OrgWriteJournalDocID,
		Key:  key,
		Plan: plan,
	})
	return mapMongoErr(err, "")
}

// DeletePendingOrgWrite removes the pending WAL entry matching key (or unconditionally if key is empty).
func (j *OrgJournalDB) DeletePendingOrgWrite(ctx context.Context, key string) error {
	if j == nil || j.metaColl == nil {
		return nil
	}
	filter := bson.M{"_id": OrgWriteJournalDocID}
	if key != "" {
		filter["key"] = key
	}
	_, err := j.metaColl.DeleteOne(ctx, filter)
	return errs.Wrap(err)
}

// ContactMongo implements repo.ContactDB over MongoDB collections.
type ContactMongo struct {
	deptColl      *mongo.Collection
	memberColl    *mongo.Collection
	metaColl      *mongo.Collection
	empRecordColl *mongo.Collection
	relColl       *mongo.Collection
	groupColl     *mongo.Collection
	requestColl   *mongo.Collection
}

type orgMetaDoc struct {
	OrgTreeMemberCounts           bool   `bson:"org_tree_member_counts,omitempty"`
	ID                            string `bson:"_id"`
	Version                       int64  `bson:"version"`
	WriteEpoch                    int64  `bson:"write_epoch,omitempty"`
	Seq                           int64  `bson:"seq,omitempty"`
	Code                          string `bson:"code,omitempty"`
	CrossDepartmentProfileDetails *bool  `bson:"cross_department_profile_details,omitempty"`
	MemberVisibility              string `bson:"member_visibility,omitempty"`
	UpdatedAt                     int64  `bson:"updated_at"`
}

var _ repo.OrgFenceDB = (*ContactMongo)(nil)

const orgSnapshotBulkBatchSize = 1000

// OrgDepartmentIndexes returns the required indexes for `org_department`.
func OrgDepartmentIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "dept_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "parent_id", Value: 1}, {Key: "sort_order", Value: 1}}},
		{Keys: bson.D{{Key: "ancestor_path", Value: 1}}},
	}
}

// UserDepartmentMemberIndexes returns the required indexes for `user_department_member`.
func UserDepartmentMemberIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "dept_id", Value: 1}, {Key: "sort_order", Value: 1}, {Key: "user_id", Value: 1}}},
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "dept_id", Value: 1}}, Options: options.Index().SetUnique(true)},
	}
}

// ContactRelationIndexes returns the required indexes for `contact_relation`.
func ContactRelationIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "owner_user_id", Value: 1}, {Key: "target_user_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "owner_user_id", Value: 1}, {Key: "is_blocked", Value: 1}, {Key: "is_favorite", Value: 1}}},
		{Keys: bson.D{{Key: "owner_user_id", Value: 1}, {Key: "updated_at", Value: 1}}},
	}
}

// ContactGroupIndexes returns the required indexes for `contact_group`.
func ContactGroupIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "group_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "owner_user_id", Value: 1}, {Key: "sort_order", Value: 1}}},
	}
}

// ContactRequestIndexes returns the required indexes for `contact_request`.
func ContactRequestIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "request_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "to_user_id", Value: 1}, {Key: "status", Value: 1}, {Key: "created_at", Value: -1}}},
		{Keys: bson.D{{Key: "to_user_id", Value: 1}, {Key: "created_at", Value: -1}}},
		{Keys: bson.D{{Key: "from_user_id", Value: 1}, {Key: "created_at", Value: -1}}},
		{Keys: bson.D{{Key: "from_user_id", Value: 1}, {Key: "to_user_id", Value: 1}, {Key: "status", Value: 1}}},
	}
}

// OrgEmployeeRecordIndexes returns the required indexes for `org_employee_record`.
func OrgEmployeeRecordIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "record_id", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "employee_no", Value: 1}}, Options: options.Index().SetUnique(true)},
		{Keys: bson.D{{Key: "user_id", Value: 1}, {Key: "joined_at", Value: -1}}},
		{Keys: bson.D{{Key: "status", Value: 1}, {Key: "updated_at", Value: -1}}},
	}
}

func newContactCollections(db *mongo.Database) *ContactMongo {
	return &ContactMongo{
		deptColl:      db.Collection(orgDeptCollectionName),
		memberColl:    db.Collection(deptMemberCollectionName),
		metaColl:      db.Collection(orgMetaCollectionName),
		empRecordColl: db.Collection(empRecordCollectionName),
		relColl:       db.Collection(contactRelCollectionName),
		groupColl:     db.Collection(contactGroupCollectionName),
		requestColl:   db.Collection(contactReqCollectionName),
	}
}

// NewContactMongo initializes ContactMongo and creates all required organization and contact indexes.
func NewContactMongo(db *mongo.Database) (*ContactMongo, error) {
	if db == nil {
		return nil, errs.ErrArgs.WrapMsg("mongo database is nil")
	}
	ctx := context.Background()
	cm := newContactCollections(db)

	if err := ensureIndexes(ctx, cm.deptColl, OrgDepartmentIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, cm.memberColl, UserDepartmentMemberIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, cm.relColl, ContactRelationIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, cm.groupColl, ContactGroupIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, cm.requestColl, ContactRequestIndexes()); err != nil {
		return nil, err
	}
	if err := ensureIndexes(ctx, cm.empRecordColl, OrgEmployeeRecordIndexes()); err != nil {
		return nil, err
	}
	return cm, nil
}

// NewContactDB initializes the MongoDB contact and organization repository as repo.ContactDB.
func NewContactDB(db *mongo.Database) (repo.ContactDB, error) {
	return NewContactMongo(db)
}

// EnsureOrgJournal returns an OrgJournalDB backed by this repository's `org_meta` collection.
func (c *ContactMongo) EnsureOrgJournal() *OrgJournalDB {
	if c == nil || c.metaColl == nil {
		return &OrgJournalDB{}
	}
	return &OrgJournalDB{metaColl: c.metaColl}
}

// LoadPendingOrgWrite loads the pending WAL organization write if one exists.
func (c *ContactMongo) LoadPendingOrgWrite(ctx context.Context) (*PendingOrgWrite, error) {
	return c.EnsureOrgJournal().LoadPendingOrgWrite(ctx)
}

// SavePendingOrgWrite persists a WAL organization write plan before applying mutations.
func (c *ContactMongo) SavePendingOrgWrite(ctx context.Context, key string, plan []byte) error {
	return c.EnsureOrgJournal().SavePendingOrgWrite(ctx, key, plan)
}

// DeletePendingOrgWrite removes a completed WAL organization write plan.
func (c *ContactMongo) DeletePendingOrgWrite(ctx context.Context, key string) error {
	return c.EnsureOrgJournal().DeletePendingOrgWrite(ctx, key)
}

func deterministicDeptID(parentID, name string) string {
	sum := sha256.Sum256([]byte(parentID + "\x00" + strings.TrimSpace(name)))
	return "dept_" + hex.EncodeToString(sum[:8])
}

// Missing metadata is valid before the first commit. A read error must
// never authorize replay over a possibly newer committed snapshot.
func (c *ContactMongo) getMetaDoc(ctx context.Context) (orgMetaDoc, bool, error) {
	if c.metaColl == nil {
		return orgMetaDoc{}, false, nil
	}
	var doc orgMetaDoc
	err := c.metaColl.FindOne(ctx, bson.M{"_id": orgTreeMetaDocID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return orgMetaDoc{}, false, nil
	}
	if err != nil {
		return orgMetaDoc{}, false, errs.Wrap(err)
	}
	return doc, true, nil
}

func (c *ContactMongo) getMetaVersion(ctx context.Context) (int64, error) {
	doc, _, err := c.getMetaDoc(ctx)
	return doc.Version, err
}

func (c *ContactMongo) maxDeptVersion(ctx context.Context) (int64, error) {
	if c.deptColl == nil {
		return 0, nil
	}
	var maxVer int64
	for _, field := range []string{"version", "updated_at"} {
		var doc model.OrgDepartment
		err := c.deptColl.FindOne(
			ctx,
			bson.M{},
			options.FindOne().
				SetSort(bson.D{{Key: field, Value: -1}}).
				SetProjection(bson.M{"version": 1, "updated_at": 1}),
		).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return maxVer, nil
		}
		if err != nil {
			return 0, errs.Wrap(err)
		}
		if doc.Version > maxVer {
			maxVer = doc.Version
		}
		if doc.UpdatedAt > maxVer {
			maxVer = doc.UpdatedAt
		}
	}
	return maxVer, nil
}

func (c *ContactMongo) casMetaVersion(ctx context.Context, prev orgMetaDoc, exists bool, nextVersion, updatedAt int64) (bool, error) {
	if c.metaColl == nil {
		return true, nil
	}
	if !exists {
		_, err := c.metaColl.InsertOne(ctx, orgMetaDoc{
			ID:         orgTreeMetaDocID,
			Version:    nextVersion,
			WriteEpoch: 1,
			UpdatedAt:  updatedAt,
		})
		if mongo.IsDuplicateKeyError(err) {
			return false, nil
		}
		return err == nil, errs.Wrap(err)
	}
	filter := bson.M{
		"_id":         orgTreeMetaDocID,
		"version":     prev.Version,
		"write_epoch": prev.WriteEpoch,
	}
	if prev.WriteEpoch == 0 {
		// Match legacy documents created before write_epoch existed.
		filter = bson.M{
			"_id":     orgTreeMetaDocID,
			"version": prev.Version,
			"$or": []bson.M{
				{"write_epoch": bson.M{"$exists": false}},
				{"write_epoch": int64(0)},
			},
		}
	}
	res, err := c.metaColl.UpdateOne(ctx, filter, bson.M{
		"$set": bson.M{
			"version":    nextVersion,
			"updated_at": updatedAt,
		},
		"$inc": bson.M{
			"write_epoch": int64(1),
		},
	})
	if err != nil {
		return false, errs.Wrap(err)
	}
	return res.MatchedCount == 1, nil
}

// ClaimOrgWriteFence atomically verifies expectedVersion (when checkVersion is true)
// and advances both version and write_epoch in `org_meta` as the fencing gate for org writes.
func (c *ContactMongo) ClaimOrgWriteFence(ctx context.Context, expectedVersion int64, checkVersion bool, minVersion int64) (int64, error) {
	meta, exists, err := c.getMetaDoc(ctx)
	if err != nil {
		return 0, err
	}
	prev := meta.Version
	if !checkVersion || !exists || meta.Version == 0 {
		deptMax, dErr := c.maxDeptVersion(ctx)
		if dErr != nil {
			return 0, dErr
		}
		if deptMax > prev {
			prev = deptMax
		}
	}
	if checkVersion && expectedVersion != prev {
		return 0, fmt.Errorf("claim org write fence: %w", repo.ErrOrgWriteSuperseded)
	}
	next := minVersion
	if next <= 0 {
		next = time.Now().UnixMilli()
	}
	if next <= prev {
		next = prev + 1
	}
	ok, err := c.casMetaVersion(ctx, meta, exists, next, next)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("claim org write fence: %w", repo.ErrOrgWriteSuperseded)
	}
	return next, nil
}

// BumpOrgTreeVersion advances the authoritative organization tree version in `org_meta` using CAS fencing.
func (c *ContactMongo) BumpOrgTreeVersion(ctx context.Context, minVersion int64) (int64, error) {
	inTx := mongo.SessionFromContext(ctx) != nil
	attempts := 5
	if inTx {
		attempts = 1
	}
	for i := 0; i < attempts; i++ {
		now := time.Now().UnixMilli()
		meta, exists, err := c.getMetaDoc(ctx)
		if err != nil {
			return 0, err
		}
		next := now
		if minVersion > next {
			next = minVersion
		}
		if meta.Version >= next {
			next = meta.Version + 1
		}
		ok, err := c.casMetaVersion(ctx, meta, exists, next, now)
		if err != nil {
			return 0, err
		}
		if ok {
			return next, nil
		}
		if inTx {
			return 0, fmt.Errorf("bump org tree version: %w", repo.ErrOrgWriteSuperseded)
		}
	}
	return 0, fmt.Errorf("bump org tree version: %w", repo.ErrOrgWriteSuperseded)
}

// ListDepartments returns all organization departments sorted by parent, sort_order, and name alongside the tree version.
func (c *ContactMongo) ListDepartments(ctx context.Context) ([]*model.OrgDepartment, int64, error) {
	opts := options.Find().SetSort(bson.D{{Key: "parent_id", Value: 1}, {Key: "sort_order", Value: 1}, {Key: "name", Value: 1}})
	depts, err := findMany[*model.OrgDepartment](ctx, c.deptColl, bson.M{}, opts)
	if err != nil {
		return nil, 0, err
	}
	maxVersion, err := c.getMetaVersion(ctx)
	if err != nil {
		return nil, 0, err
	}
	for _, d := range depts {
		if d.Version > maxVersion {
			maxVersion = d.Version
		}
		if d.UpdatedAt > maxVersion {
			maxVersion = d.UpdatedAt
		}
	}
	return depts, maxVersion, nil
}

// GetDepartment fetches a department by dept_id.
func (c *ContactMongo) GetDepartment(ctx context.Context, deptID string) (*model.OrgDepartment, error) {
	dept, err := findOne[model.OrgDepartment](ctx, c.deptColl, bson.M{"dept_id": deptID})
	if err != nil {
		return nil, mapMongoErr(err, "department not found")
	}
	return dept, nil
}

// UpsertDepartment creates or updates a department document by dept_id.
func (c *ContactMongo) UpsertDepartment(ctx context.Context, dept *model.OrgDepartment) error {
	now := time.Now().UnixMilli()
	if dept.UpdatedAt == 0 {
		dept.UpdatedAt = now
	}
	if dept.Version == 0 {
		dept.Version = now
	}
	_, err := c.deptColl.UpdateOne(ctx,
		bson.M{"dept_id": dept.DeptID},
		bson.M{"$set": dept},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// EnsureDepartmentPath creates missing departments along a slash-separated hierarchy path.
func (c *ContactMongo) EnsureDepartmentPath(ctx context.Context, slashPath string) ([]*model.OrgDepartment, error) {
	if strings.TrimSpace(strings.ReplaceAll(slashPath, "/", "")) == "" {
		return nil, nil
	}
	depts, err := findMany[*model.OrgDepartment](ctx, c.deptColl, bson.M{})
	if err != nil {
		return nil, err
	}
	return c.EnsureDepartmentPathInCatalog(ctx, slashPath, repo.NewDepartmentCatalog(depts))
}

// EnsureDepartmentPathInCatalog resolves against the caller's locked snapshot.
// The caller adds the returned departments to the catalog after a successful write.
func (c *ContactMongo) EnsureDepartmentPathInCatalog(ctx context.Context, slashPath string, catalog *repo.DepartmentCatalog) ([]*model.OrgDepartment, error) {
	prefix, missing, err := catalog.Resolve(slashPath)
	if err != nil || len(prefix)+len(missing) == 0 {
		return nil, err
	}
	if _, err := c.EnsureOrgCode(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	parentID, ancestorPath := "", "/"
	result := make([]*model.OrgDepartment, 0, len(prefix)+len(missing))
	var writes []mongo.WriteModel
	for _, existing := range prefix {
		d := *existing
		if d.DeptCode == "" {
			code, err := c.AllocateDeptCode(ctx)
			if err != nil {
				return nil, err
			}
			d.DeptCode, d.Version, d.UpdatedAt = code, now, now
			writes = append(writes, mongo.NewUpdateOneModel().
				SetFilter(bson.M{"dept_id": d.DeptID}).
				SetUpdate(bson.M{"$set": bson.M{"dept_code": code, "version": now, "updated_at": now}}))
		}
		result = append(result, &d)
		parentID = d.DeptID
		ancestorPath += parentID + "/"
	}
	// A legacy path-derived ID may now belong to a renamed or moved node.
	// Never upsert a new department over an existing identity.
	reserved := make(map[string]bool, len(missing))
	for _, name := range missing {
		deptID := deterministicDeptID(parentID, name)
		for catalog.ByID(deptID) != nil || reserved[deptID] {
			deptID = "dept_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
		}
		reserved[deptID] = true
		deptCode, err := c.AllocateDeptCode(ctx)
		if err != nil {
			return nil, err
		}
		dept := &model.OrgDepartment{
			DeptID:       deptID,
			DeptCode:     deptCode,
			ParentID:     parentID,
			Name:         name,
			AncestorPath: ancestorPath,
			Version:      now,
			UpdatedAt:    now,
		}
		writes = append(writes, mongo.NewInsertOneModel().SetDocument(dept))
		result = append(result, dept)
		parentID = deptID
		ancestorPath += deptID + "/"
	}
	if len(writes) > 0 {
		if _, err := c.deptColl.BulkWrite(ctx, writes); err != nil {
			return nil, errs.Wrap(err)
		}
	}
	return result, nil
}

// SetUserDepartments replaces the ordered department membership edges for userID.
func (c *ContactMongo) SetUserDepartments(ctx context.Context, userID string, deptIDs []string, isLeader bool) error {
	now := time.Now().UnixMilli()
	seen := make(map[string]struct{}, len(deptIDs))
	cleaned := make([]string, 0, len(deptIDs))
	for _, id := range deptIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			cleaned = append(cleaned, id)
		}
	}
	if _, err := c.memberColl.DeleteMany(ctx, bson.M{"user_id": userID, "dept_id": bson.M{"$nin": cleaned}}); err != nil {
		return errs.Wrap(err)
	}
	for i, deptID := range cleaned {
		doc := &model.UserDepartmentMember{
			DeptID:    deptID,
			UserID:    userID,
			IsLeader:  isLeader,
			SortOrder: int32(i),
			UpdatedAt: now,
		}
		if _, err := c.memberColl.UpdateOne(ctx,
			bson.M{"user_id": userID, "dept_id": deptID},
			bson.M{"$set": doc},
			options.Update().SetUpsert(true),
		); err != nil {
			return errs.Wrap(err)
		}
	}
	return nil
}

// ListDepartmentMembers returns paginated members of deptID ordered by leader status, sort_order, and user_id.
func (c *ContactMongo) ListDepartmentMembers(ctx context.Context, deptID string, offset, limit int64) ([]*model.UserDepartmentMember, int64, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}
	filter := bson.M{"dept_id": deptID}
	total, err := c.memberColl.CountDocuments(ctx, filter)
	if err != nil {
		return nil, 0, errs.Wrap(err)
	}
	opts := options.Find().
		SetSort(bson.D{{Key: "is_leader", Value: -1}, {Key: "sort_order", Value: 1}, {Key: "user_id", Value: 1}}).
		SetSkip(offset).
		SetLimit(limit)
	members, err := findMany[*model.UserDepartmentMember](ctx, c.memberColl, filter, opts)
	if err != nil {
		return nil, 0, err
	}
	return members, total, nil
}

// ListUserDepartments returns all department memberships for userID.
func (c *ContactMongo) ListUserDepartments(ctx context.Context, userID string) ([]*model.UserDepartmentMember, error) {
	return findMany[*model.UserDepartmentMember](ctx, c.memberColl, bson.M{"user_id": userID})
}

// ListUsersDepartments returns department memberships grouped by user_id.
func (c *ContactMongo) ListUsersDepartments(ctx context.Context, userIDs []string) (map[string][]*model.UserDepartmentMember, error) {
	out := make(map[string][]*model.UserDepartmentMember, len(userIDs))
	if len(userIDs) == 0 {
		return out, nil
	}
	members, err := findMany[*model.UserDepartmentMember](ctx, c.memberColl, bson.M{"user_id": bson.M{"$in": userIDs}})
	if err != nil {
		return nil, err
	}
	for _, m := range members {
		out[m.UserID] = append(out[m.UserID], m)
	}
	return out, nil
}

// ListAllDepartmentMembers returns all department membership records ordered deterministically.
func (c *ContactMongo) ListAllDepartmentMembers(ctx context.Context) ([]*model.UserDepartmentMember, error) {
	opts := options.Find().SetSort(bson.D{{Key: "dept_id", Value: 1}, {Key: "is_leader", Value: -1}, {Key: "sort_order", Value: 1}, {Key: "user_id", Value: 1}})
	return findMany[*model.UserDepartmentMember](ctx, c.memberColl, bson.M{}, opts)
}

func execBulkBatches(ctx context.Context, coll *mongo.Collection, models []mongo.WriteModel) error {
	if len(models) == 0 {
		return nil
	}
	opts := options.BulkWrite().SetOrdered(false)
	for start := 0; start < len(models); start += orgSnapshotBulkBatchSize {
		end := start + orgSnapshotBulkBatchSize
		if end > len(models) {
			end = len(models)
		}
		if _, err := coll.BulkWrite(ctx, models[start:end], opts); err != nil {
			return errs.Wrap(err)
		}
	}
	return nil
}

// ReplaceOrgSnapshotFenced applies a diff-based department and membership replacement.
// Callers must hold the transaction fence via ClaimOrgWriteFence in the same MongoDB transaction.
func (c *ContactMongo) ReplaceOrgSnapshotFenced(ctx context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, version int64) error {
	existingDepts, err := findMany[*model.OrgDepartment](ctx, c.deptColl, bson.M{})
	if err != nil {
		return err
	}
	existingDeptByID := make(map[string]*model.OrgDepartment, len(existingDepts))
	for _, d := range existingDepts {
		if d != nil {
			existingDeptByID[d.DeptID] = d
		}
	}
	keepDeptIDs := make(map[string]struct{}, len(depts))
	deptModels := make([]mongo.WriteModel, 0)
	for _, d := range depts {
		if d == nil {
			continue
		}
		keepDeptIDs[d.DeptID] = struct{}{}
		prev := existingDeptByID[d.DeptID]
		if prev != nil &&
			prev.DeptCode == d.DeptCode &&
			prev.ParentID == d.ParentID &&
			prev.Name == d.Name &&
			prev.AncestorPath == d.AncestorPath &&
			prev.SortOrder == d.SortOrder &&
			prev.MemberVisibility == d.MemberVisibility {
			continue
		}
		cp := *d
		cp.Version = version
		cp.UpdatedAt = version
		deptModels = append(deptModels, mongo.NewUpdateOneModel().
			SetFilter(bson.M{"dept_id": cp.DeptID}).
			SetUpdate(bson.M{"$set": &cp}).
			SetUpsert(true))
	}
	for id := range existingDeptByID {
		if _, keep := keepDeptIDs[id]; !keep {
			deptModels = append(deptModels, mongo.NewDeleteOneModel().
				SetFilter(bson.M{"dept_id": id}))
		}
	}
	if err := execBulkBatches(ctx, c.deptColl, deptModels); err != nil {
		return err
	}

	existingMembers, err := findMany[*model.UserDepartmentMember](ctx, c.memberColl, bson.M{})
	if err != nil {
		return err
	}
	type memberKey struct {
		deptID string
		userID string
	}
	existingMemberByKey := make(map[memberKey]*model.UserDepartmentMember, len(existingMembers))
	for _, m := range existingMembers {
		if m != nil {
			existingMemberByKey[memberKey{deptID: m.DeptID, userID: m.UserID}] = m
		}
	}
	seenMembers := make(map[memberKey]struct{}, len(members))
	memberModels := make([]mongo.WriteModel, 0)
	for _, m := range members {
		if m == nil {
			continue
		}
		key := memberKey{deptID: m.DeptID, userID: m.UserID}
		seenMembers[key] = struct{}{}
		prev := existingMemberByKey[key]
		if prev != nil && prev.IsLeader == m.IsLeader && prev.SortOrder == m.SortOrder {
			continue
		}
		cp := *m
		cp.UpdatedAt = version
		memberModels = append(memberModels, mongo.NewUpdateOneModel().
			SetFilter(bson.M{"dept_id": cp.DeptID, "user_id": cp.UserID}).
			SetUpdate(bson.M{"$set": &cp}).
			SetUpsert(true))
	}
	for key := range existingMemberByKey {
		if _, keep := seenMembers[key]; !keep {
			memberModels = append(memberModels, mongo.NewDeleteOneModel().
				SetFilter(bson.M{"dept_id": key.deptID, "user_id": key.userID}))
		}
	}
	return execBulkBatches(ctx, c.memberColl, memberModels)
}

// ReplaceOrgSnapshot replaces the department tree and membership snapshot when minVersion supersedes current state.
func (c *ContactMongo) ReplaceOrgSnapshot(ctx context.Context, depts []*model.OrgDepartment, members []*model.UserDepartmentMember, minVersion int64) (int64, error) {
	// Inside a MongoDB transaction, claim the org_tree_meta write lock first and apply a diff update.
	if mongo.SessionFromContext(ctx) != nil {
		meta, exists, err := c.getMetaDoc(ctx)
		if err != nil {
			return 0, err
		}
		if meta.Version >= minVersion {
			if meta.Version == minVersion {
				return minVersion, nil
			}
			return 0, fmt.Errorf("replace org snapshot: %w", repo.ErrOrgWriteSuperseded)
		}
		fencedVer, err := c.ClaimOrgWriteFence(ctx, meta.Version, exists, minVersion)
		if err != nil {
			return 0, err
		}
		if err := c.ReplaceOrgSnapshotFenced(ctx, depts, members, fencedVer); err != nil {
			return 0, err
		}
		return fencedVer, nil
	}

	// Non-transactional legacy path (standalone WAL recovery): keep org_tree_meta written last with CAS fencing.
	version := minVersion
	meta, exists, err := c.getMetaDoc(ctx)
	if err != nil {
		return 0, err
	}
	prev := meta.Version
	if prev >= version {
		if prev == version {
			return version, nil
		}
		return 0, fmt.Errorf("replace org snapshot: %w", repo.ErrOrgWriteSuperseded)
	}

	keepDeptIDs := make([]string, 0, len(depts))
	for _, d := range depts {
		d.Version = version
		d.UpdatedAt = version
		keepDeptIDs = append(keepDeptIDs, d.DeptID)
	}

	if _, err := c.deptColl.DeleteMany(ctx, bson.M{"dept_id": bson.M{"$nin": keepDeptIDs}}); err != nil {
		return 0, errs.Wrap(err)
	}
	for _, d := range depts {
		if _, err := c.deptColl.UpdateOne(ctx,
			bson.M{"dept_id": d.DeptID},
			bson.M{"$set": d},
			options.Update().SetUpsert(true),
		); err != nil {
			return 0, errs.Wrap(err)
		}
	}

	if _, err := c.memberColl.DeleteMany(ctx, bson.M{}); err != nil {
		return 0, errs.Wrap(err)
	}
	if len(members) > 0 {
		docs := make([]any, 0, len(members))
		for _, m := range members {
			m.UpdatedAt = version
			docs = append(docs, m)
		}
		if _, err := c.memberColl.InsertMany(ctx, docs); err != nil {
			return 0, errs.Wrap(err)
		}
	}

	if c.metaColl != nil {
		ok, err := c.casMetaVersion(ctx, meta, exists, version, version)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, fmt.Errorf("replace org snapshot: %w", repo.ErrOrgWriteSuperseded)
		}
	}
	return version, nil
}

// GetOrgTreeMemberCounts returns whether descendant member counts should be displayed in the org tree.
func (c *ContactMongo) GetOrgTreeMemberCounts(ctx context.Context) (bool, error) {
	var doc orgMetaDoc
	err := c.metaColl.FindOne(ctx, bson.M{"_id": orgSettingsMetaDocID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return doc.OrgTreeMemberCounts, errs.Wrap(err)
}

// SetOrgTreeMemberCounts persists the org_tree_member_counts setting.
func (c *ContactMongo) SetOrgTreeMemberCounts(ctx context.Context, show bool) error {
	_, err := c.metaColl.UpdateOne(ctx, bson.M{"_id": orgSettingsMetaDocID}, bson.M{
		"$set": bson.M{"org_tree_member_counts": show, "updated_at": time.Now().UnixMilli()},
	}, options.Update().SetUpsert(true))
	return errs.Wrap(err)
}

// GetCrossDepartmentProfileDetails returns whether cross-department profile details are visible (default true).
func (c *ContactMongo) GetCrossDepartmentProfileDetails(ctx context.Context) (bool, error) {
	var doc orgMetaDoc
	err := c.metaColl.FindOne(ctx, bson.M{"_id": orgSettingsMetaDocID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	if err != nil {
		return false, errs.Wrap(err)
	}
	return doc.CrossDepartmentProfileDetails == nil || *doc.CrossDepartmentProfileDetails, nil
}

// SetCrossDepartmentProfileDetails persists the cross_department_profile_details setting.
func (c *ContactMongo) SetCrossDepartmentProfileDetails(ctx context.Context, show bool) error {
	_, err := c.metaColl.UpdateOne(ctx, bson.M{"_id": orgSettingsMetaDocID}, bson.M{
		"$set": bson.M{"cross_department_profile_details": show, "updated_at": time.Now().UnixMilli()},
	}, options.Update().SetUpsert(true))
	return errs.Wrap(err)
}

// GetOrgMemberVisibility returns the normalized organization-wide member visibility setting.
func (c *ContactMongo) GetOrgMemberVisibility(ctx context.Context) (string, error) {
	if c.metaColl == nil {
		return model.OrgMemberVisibilityAll, nil
	}
	var doc orgMetaDoc
	if err := c.metaColl.FindOne(ctx, bson.M{"_id": orgSettingsMetaDocID}).Decode(&doc); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return model.OrgMemberVisibilityAll, nil
		}
		return model.OrgMemberVisibilityAll, errs.Wrap(err)
	}
	return model.NormalizeOrgMemberVisibility(doc.MemberVisibility), nil
}

// SetOrgMemberVisibility persists the normalized organization-wide member visibility setting.
func (c *ContactMongo) SetOrgMemberVisibility(ctx context.Context, visibility string) error {
	if c.metaColl == nil {
		return nil
	}
	normalized := model.NormalizeOrgMemberVisibility(visibility)
	now := time.Now().UnixMilli()
	_, err := c.metaColl.UpdateOne(
		ctx,
		bson.M{"_id": orgSettingsMetaDocID},
		bson.M{"$set": bson.M{
			"member_visibility": normalized,
			"updated_at":        now,
		}},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

func (c *ContactMongo) nextSequence(ctx context.Context, seqDocID string) (int64, error) {
	if c.metaColl == nil {
		return time.Now().UnixMilli(), nil
	}
	now := time.Now().UnixMilli()
	var doc orgMetaDoc
	err := c.metaColl.FindOneAndUpdate(
		ctx,
		bson.M{"_id": seqDocID},
		bson.M{
			"$inc": bson.M{"seq": int64(1)},
			"$set": bson.M{"updated_at": now},
		},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&doc)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	return doc.Seq, nil
}

// GetOrgCode returns the immutable organization code if initialized, or "" if not yet assigned.
func (c *ContactMongo) GetOrgCode(ctx context.Context) (string, error) {
	if c.metaColl == nil {
		return "O00001", nil
	}
	var doc orgMetaDoc
	err := c.metaColl.FindOne(ctx, bson.M{"_id": orgCodeMetaDocID}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", nil
	}
	if err != nil {
		return "", errs.Wrap(err)
	}
	return doc.Code, nil
}

// EnsureOrgCode initializes (idempotently) and returns the immutable organization code.
func (c *ContactMongo) EnsureOrgCode(ctx context.Context) (string, error) {
	if c.metaColl == nil {
		return "O00001", nil
	}
	var doc orgMetaDoc
	if err := c.metaColl.FindOne(ctx, bson.M{"_id": orgCodeMetaDocID}).Decode(&doc); err == nil && doc.Code != "" {
		return doc.Code, nil
	}
	seq, err := c.nextSequence(ctx, orgCodeSeqDocID)
	if err != nil {
		return "", err
	}
	candidate := fmt.Sprintf("O%05d", seq)
	now := time.Now().UnixMilli()
	_, err = c.metaColl.UpdateOne(
		ctx,
		bson.M{"_id": orgCodeMetaDocID},
		bson.M{
			"$setOnInsert": orgMetaDoc{
				ID:        orgCodeMetaDocID,
				Code:      candidate,
				UpdatedAt: now,
			},
		},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		return "", errs.Wrap(err)
	}
	if err := c.metaColl.FindOne(ctx, bson.M{"_id": orgCodeMetaDocID}).Decode(&doc); err == nil && doc.Code != "" {
		return doc.Code, nil
	}
	return candidate, nil
}

// AllocateDeptCode allocates a unique department code (`D%05d`).
func (c *ContactMongo) AllocateDeptCode(ctx context.Context) (string, error) {
	for i := 0; i < 16; i++ {
		seq, err := c.nextSequence(ctx, deptCodeSeqDocID)
		if err != nil {
			return "", err
		}
		code := fmt.Sprintf("D%05d", seq)
		cnt, err := c.deptColl.CountDocuments(ctx, bson.M{"dept_code": code}, options.Count().SetLimit(1))
		if err != nil {
			return "", errs.Wrap(err)
		}
		if cnt == 0 {
			return code, nil
		}
	}
	return "", errs.ErrInternalServer.WrapMsg("failed to allocate unique department code")
}

// AllocateEmployeeNo allocates a unique, never-reused employee number (`E%05d`).
func (c *ContactMongo) AllocateEmployeeNo(ctx context.Context) (string, error) {
	for i := 0; i < 64; i++ {
		seq, err := c.nextSequence(ctx, empNoSeqDocID)
		if err != nil {
			return "", err
		}
		empNo := fmt.Sprintf("E%05d", seq)
		if c.empRecordColl == nil {
			return empNo, nil
		}
		cnt, err := c.empRecordColl.CountDocuments(ctx, bson.M{"employee_no": empNo}, options.Count().SetLimit(1))
		if err != nil {
			return "", errs.Wrap(err)
		}
		if cnt == 0 {
			return empNo, nil
		}
	}
	return "", errs.ErrInternalServer.WrapMsg("failed to allocate unique employee number")
}

// CreateEmployeeRecord creates an employment history record in `org_employee_record`.
func (c *ContactMongo) CreateEmployeeRecord(ctx context.Context, rec *model.OrgEmployeeRecord) error {
	if rec == nil {
		return nil
	}
	now := time.Now().UnixMilli()
	suppliedID := strings.TrimSpace(rec.RecordID) != ""
	if !suppliedID {
		rec.RecordID = "emprec_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	}
	if rec.Status == 0 {
		rec.Status = model.OrgEmployeeStatusActive
	}
	if rec.JoinedAt == 0 {
		rec.JoinedAt = now
	}
	rec.UpdatedAt = now
	if suppliedID {
		_, err := c.empRecordColl.UpdateOne(ctx, bson.M{"record_id": rec.RecordID, "user_id": rec.UserID, "employee_no": rec.EmployeeNo},
			bson.M{"$setOnInsert": rec}, options.Update().SetUpsert(true))
		return mapMongoErr(err, "")
	}
	_, err := c.empRecordColl.InsertOne(ctx, rec)
	return mapMongoErr(err, "")
}

// UpdateActiveEmployeeRecord updates mutable snapshot fields on active employee records for userID.
func (c *ContactMongo) UpdateActiveEmployeeRecord(ctx context.Context, userID, nickname, jobTitle string, deptNames []string) error {
	userID = strings.TrimSpace(userID)
	if userID == "" || c.empRecordColl == nil {
		return nil
	}
	setFields := bson.M{
		"updated_at": time.Now().UnixMilli(),
	}
	if nickname != "" {
		setFields["nickname"] = nickname
	}
	setFields["job_title"] = jobTitle
	if deptNames != nil {
		setFields["dept_names"] = deptNames
	}
	_, err := c.empRecordColl.UpdateMany(
		ctx,
		bson.M{"user_id": userID, "status": model.OrgEmployeeStatusActive},
		bson.M{"$set": setFields},
	)
	return errs.Wrap(err)
}

// MarkEmployeeRecordRemoved transitions active employee records for userID to removed status.
func (c *ContactMongo) MarkEmployeeRecordRemoved(
	ctx context.Context,
	userID string,
	removedAt int64,
	reason, removedByUserID, removedByAccount string,
	lastDeptNames []string,
) (int64, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" || c.empRecordColl == nil {
		return 0, nil
	}
	if removedAt <= 0 {
		removedAt = time.Now().UnixMilli()
	}
	setFields := bson.M{
		"status":             model.OrgEmployeeStatusRemoved,
		"removed_at":         removedAt,
		"removed_reason":     strings.TrimSpace(reason),
		"removed_by_user_id": strings.TrimSpace(removedByUserID),
		"removed_by_account": strings.TrimSpace(removedByAccount),
		"updated_at":         removedAt,
	}
	if len(lastDeptNames) > 0 {
		setFields["dept_names"] = lastDeptNames
	}
	res, err := c.empRecordColl.UpdateMany(
		ctx,
		bson.M{"user_id": userID, "status": model.OrgEmployeeStatusActive},
		bson.M{"$set": setFields},
	)
	if err != nil {
		return 0, errs.Wrap(err)
	}
	return res.ModifiedCount, nil
}

// ListUserEmployeeRecords lists employment records for userID sorted newest first.
func (c *ContactMongo) ListUserEmployeeRecords(ctx context.Context, userID string) ([]*model.OrgEmployeeRecord, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" || c.empRecordColl == nil {
		return []*model.OrgEmployeeRecord{}, nil
	}
	opts := options.Find().SetSort(bson.D{{Key: "joined_at", Value: -1}, {Key: "updated_at", Value: -1}})
	return findMany[*model.OrgEmployeeRecord](ctx, c.empRecordColl, bson.M{"user_id": userID}, opts)
}

// ListAllEmployeeRecords lists all employment records sorted by updated_at and joined_at descending.
func (c *ContactMongo) ListAllEmployeeRecords(ctx context.Context) ([]*model.OrgEmployeeRecord, error) {
	if c.empRecordColl == nil {
		return []*model.OrgEmployeeRecord{}, nil
	}
	opts := options.Find().SetSort(bson.D{{Key: "updated_at", Value: -1}, {Key: "joined_at", Value: -1}})
	return findMany[*model.OrgEmployeeRecord](ctx, c.empRecordColl, bson.M{}, opts)
}

// ListRelations returns contact relations owned by ownerUserID, optionally filtered by updatedAfterMs.
func (c *ContactMongo) ListRelations(ctx context.Context, ownerUserID string, updatedAfterMs int64) ([]*model.ContactRelation, error) {
	filter := bson.M{"owner_user_id": ownerUserID}
	if updatedAfterMs > 0 {
		filter["updated_at"] = bson.M{"$gt": updatedAfterMs}
	}
	opts := options.Find().SetSort(bson.D{{Key: "is_favorite", Value: -1}, {Key: "updated_at", Value: -1}})
	return findMany[*model.ContactRelation](ctx, c.relColl, filter, opts)
}

// GetRelation fetches a single contact relation for (ownerUserID, targetUserID).
func (c *ContactMongo) GetRelation(ctx context.Context, ownerUserID, targetUserID string) (*model.ContactRelation, error) {
	rel, err := findOne[model.ContactRelation](ctx, c.relColl, bson.M{
		"owner_user_id":  ownerUserID,
		"target_user_id": targetUserID,
	})
	if err != nil {
		return nil, mapMongoErr(err, "contact relation not found")
	}
	return rel, nil
}

// UpsertRelation creates or updates a directional contact relation.
func (c *ContactMongo) UpsertRelation(ctx context.Context, rel *model.ContactRelation) error {
	now := time.Now().UnixMilli()
	if rel.CreatedAt == 0 {
		rel.CreatedAt = now
	}
	rel.UpdatedAt = now
	if rel.GroupIDs == nil {
		rel.GroupIDs = []string{}
	}
	_, err := c.relColl.UpdateOne(ctx,
		bson.M{"owner_user_id": rel.OwnerUserID, "target_user_id": rel.TargetUserID},
		bson.M{
			"$set": bson.M{
				"remark":      rel.Remark,
				"is_favorite": rel.IsFavorite,
				"is_intimate": rel.IsIntimate,
				"is_blocked":  rel.IsBlocked,
				"group_ids":   rel.GroupIDs,
				"source_type": rel.SourceType,
				"updated_at":  rel.UpdatedAt,
			},
			"$setOnInsert": bson.M{
				"owner_user_id":  rel.OwnerUserID,
				"target_user_id": rel.TargetUserID,
				"created_at":     rel.CreatedAt,
			},
		},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// EnsurePersonalContact upgrades a relation to personal-add while preserving existing owner preferences.
func (c *ContactMongo) EnsurePersonalContact(ctx context.Context, ownerUserID, targetUserID string) (*model.ContactRelation, error) {
	now := time.Now().UnixMilli()
	var rel model.ContactRelation
	err := c.relColl.FindOneAndUpdate(ctx,
		bson.M{"owner_user_id": ownerUserID, "target_user_id": targetUserID},
		bson.M{
			"$set":         bson.M{"source_type": model.ContactSourcePersonalAdd, "updated_at": now},
			"$setOnInsert": bson.M{"created_at": now, "group_ids": []string{}},
		},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After),
	).Decode(&rel)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	return &rel, nil
}

// RemoveRelation deletes a directional contact relation.
func (c *ContactMongo) RemoveRelation(ctx context.Context, ownerUserID, targetUserID string) error {
	_, err := c.relColl.DeleteOne(ctx, bson.M{"owner_user_id": ownerUserID, "target_user_id": targetUserID})
	return errs.Wrap(err)
}

// IsBlocked reports whether ownerUserID has blocked targetUserID.
func (c *ContactMongo) IsBlocked(ctx context.Context, ownerUserID, targetUserID string) (bool, error) {
	cnt, err := c.relColl.CountDocuments(ctx, bson.M{
		"owner_user_id":  ownerUserID,
		"target_user_id": targetUserID,
		"is_blocked":     true,
	}, options.Count().SetLimit(1))
	if err != nil {
		return false, errs.Wrap(err)
	}
	return cnt > 0, nil
}

// FindUsersBlockingViewer returns the subset of ownerIDs that have blocked viewerID
// using a single $in query against `contact_relation`.
func (c *ContactMongo) FindUsersBlockingViewer(ctx context.Context, ownerIDs []string, viewerID string) (map[string]bool, error) {
	out := make(map[string]bool)
	viewerID = strings.TrimSpace(viewerID)
	if viewerID == "" || len(ownerIDs) == 0 || c.relColl == nil {
		return out, nil
	}
	seen := make(map[string]struct{}, len(ownerIDs))
	unique := make([]string, 0, len(ownerIDs))
	for _, raw := range ownerIDs {
		id := strings.TrimSpace(raw)
		if id == "" || id == viewerID {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return out, nil
	}
	opts := options.Find().SetProjection(bson.M{"owner_user_id": 1, "_id": 0})
	cursor, err := c.relColl.Find(ctx, bson.M{
		"owner_user_id":  bson.M{"$in": unique},
		"target_user_id": viewerID,
		"is_blocked":     true,
	}, opts)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	defer cursor.Close(ctx)
	var docs []struct {
		OwnerUserID string `bson:"owner_user_id"`
	}
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, errs.Wrap(err)
	}
	for _, doc := range docs {
		if doc.OwnerUserID != "" {
			out[doc.OwnerUserID] = true
		}
	}
	return out, nil
}

// ListGroups returns all personal contact groups owned by ownerUserID.
func (c *ContactMongo) ListGroups(ctx context.Context, ownerUserID string) ([]*model.ContactGroup, error) {
	opts := options.Find().SetSort(bson.D{{Key: "sort_order", Value: 1}, {Key: "updated_at", Value: 1}})
	return findMany[*model.ContactGroup](ctx, c.groupColl, bson.M{"owner_user_id": ownerUserID}, opts)
}

// UpsertGroup creates or updates a personal contact group.
func (c *ContactMongo) UpsertGroup(ctx context.Context, group *model.ContactGroup) error {
	group.UpdatedAt = time.Now().UnixMilli()
	_, err := c.groupColl.UpdateOne(ctx,
		bson.M{"group_id": group.GroupID, "owner_user_id": group.OwnerUserID},
		bson.M{"$set": group},
		options.Update().SetUpsert(true),
	)
	return errs.Wrap(err)
}

// DeleteGroup deletes a personal contact group and pulls its group_id from related contacts.
func (c *ContactMongo) DeleteGroup(ctx context.Context, ownerUserID, groupID string) error {
	if _, err := c.groupColl.DeleteOne(ctx, bson.M{"group_id": groupID, "owner_user_id": ownerUserID}); err != nil {
		return errs.Wrap(err)
	}
	// Remove dangling group_id reference from user's contact relations.
	_, err := c.relColl.UpdateMany(ctx,
		bson.M{"owner_user_id": ownerUserID, "group_ids": groupID},
		bson.M{"$pull": bson.M{"group_ids": groupID}, "$set": bson.M{"updated_at": time.Now().UnixMilli()}},
	)
	return errs.Wrap(err)
}

// CreateRequest inserts a new contact friend request.
func (c *ContactMongo) CreateRequest(ctx context.Context, req *model.ContactRequest) error {
	if req.CreatedAt == 0 {
		req.CreatedAt = time.Now().UnixMilli()
	}
	_, err := c.requestColl.InsertOne(ctx, req)
	return mapMongoErr(err, "")
}

// GetRequest fetches a contact request by request_id.
func (c *ContactMongo) GetRequest(ctx context.Context, requestID string) (*model.ContactRequest, error) {
	req, err := findOne[model.ContactRequest](ctx, c.requestColl, bson.M{"request_id": requestID})
	if err != nil {
		return nil, mapMongoErr(err, "contact request not found")
	}
	return req, nil
}

// FindPendingRequest returns an active pending/accepting contact request between fromUserID and toUserID, or (nil, nil).
func (c *ContactMongo) FindPendingRequest(ctx context.Context, fromUserID, toUserID string) (*model.ContactRequest, error) {
	req, err := findOne[model.ContactRequest](ctx, c.requestColl, bson.M{
		"from_user_id": fromUserID,
		"to_user_id":   toUserID,
		"status":       bson.M{"$in": []int32{model.ContactRequestPending, model.ContactRequestAccepting}},
	})
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		return nil, errs.Wrap(err)
	}
	return req, nil
}

// UpdateRequestStatus performs a CAS transition on contact_request.status.
func (c *ContactMongo) UpdateRequestStatus(ctx context.Context, requestID string, expectedStatus, newStatus int32, handledAt int64) (bool, error) {
	res, err := c.requestColl.UpdateOne(ctx,
		bson.M{"request_id": requestID, "status": expectedStatus},
		bson.M{"$set": bson.M{"status": newStatus, "handled_at": handledAt}},
	)
	if err != nil {
		return false, errs.Wrap(err)
	}
	return res.ModifiedCount > 0, nil
}

// ListRequests lists incoming and outgoing contact requests involving userID.
func (c *ContactMongo) ListRequests(ctx context.Context, userID string, limit int64) ([]*model.ContactRequest, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	filter := bson.M{
		"$or": []bson.M{
			{"to_user_id": userID},
			{"from_user_id": userID},
		},
	}
	opts := options.Find().SetSort(bson.D{{Key: "created_at", Value: -1}}).SetLimit(limit)
	return findMany[*model.ContactRequest](ctx, c.requestColl, filter, opts)
}
