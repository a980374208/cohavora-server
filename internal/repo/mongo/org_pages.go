// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package mongo

import (
	"context"
	"regexp"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// OrgPageSize is the fixed page size (100 rows) used by admin organization console queries.
const OrgPageSize int64 = 100

// OrgPageReader provides read-only paginated queries and overview aggregations for the admin organization console.
type OrgPageReader struct {
	users       *mongo.Collection
	departments *mongo.Collection
	members     *mongo.Collection
	records     *mongo.Collection
	contacts    *ContactMongo
}

// NewOrgPageReader constructs an OrgPageReader bound to db without mutating collection indexes.
func NewOrgPageReader(db *mongo.Database) *OrgPageReader {
	if db == nil {
		return nil
	}
	return &OrgPageReader{
		users:       db.Collection(userCollectionName),
		departments: db.Collection(orgDeptCollectionName),
		members:     db.Collection(deptMemberCollectionName),
		records:     db.Collection(empRecordCollectionName),
		contacts:    newContactCollections(db),
	}
}

// OrgDeptItem describes a department node returned in organization overview payloads.
type OrgDeptItem struct {
	DeptID           string `json:"deptID"`
	DeptCode         string `json:"deptCode,omitempty"`
	ParentID         string `json:"parentID"`
	Name             string `json:"name"`
	AncestorPath     string `json:"ancestorPath,omitempty"`
	SortOrder        int32  `json:"sortOrder"`
	MemberVisibility string `json:"memberVisibility,omitempty"`
	Version          int64  `json:"version,omitempty"`
}

// OrgMemberItem describes a department-user membership edge in console payloads.
type OrgMemberItem struct {
	DeptID    string `json:"deptID"`
	UserID    string `json:"userID"`
	IsLeader  bool   `json:"isLeader"`
	SortOrder int32  `json:"sortOrder"`
}

// OrgUserItem describes a user row projected for the admin organization console.
type OrgUserItem struct {
	UserID         string   `json:"userID"`
	Account        string   `json:"account"`
	Nickname       string   `json:"nickname"`
	EmployeeNo     string   `json:"employeeNo"`
	Email          string   `json:"email"`
	Phone          string   `json:"phone"`
	JobTitle       string   `json:"jobTitle"`
	Signature      string   `json:"signature"`
	PrimaryDeptIDs []string `json:"primaryDeptIDs"`
	InOrgDirectory bool     `json:"inOrgDirectory"`
	Status         int32    `json:"status"`
}

// OrgEmployeeRecordItem describes an employee history entry in console payloads.
type OrgEmployeeRecordItem struct {
	RecordID         string   `json:"recordID"`
	OrgCode          string   `json:"orgCode,omitempty"`
	EmployeeNo       string   `json:"employeeNo"`
	UserID           string   `json:"userID"`
	Account          string   `json:"account"`
	Nickname         string   `json:"nickname"`
	JobTitle         string   `json:"jobTitle,omitempty"`
	DeptNames        []string `json:"deptNames,omitempty"`
	Status           int32    `json:"status"` // 1=active, 2=removed
	JoinedAtMs       int64    `json:"joinedAtMs"`
	RemovedAtMs      int64    `json:"removedAtMs,omitempty"`
	RemovedReason    string   `json:"removedReason,omitempty"`
	RemovedByAccount string   `json:"removedByAccount,omitempty"`
}

// OrgDepartmentCounts holds direct member and leader counts for a single department.
type OrgDepartmentCounts struct {
	DeptID  string `bson:"_id" json:"deptID"`
	Members int64  `bson:"members" json:"members"`
	Leaders int64  `bson:"leaders" json:"leaders"`
}

// OrgTreeMemberGroup aggregates users sharing the exact same set of department IDs.
type OrgTreeMemberGroup struct {
	DeptIDs []string `bson:"_id" json:"deptIDs"`
	Count   int64    `bson:"count" json:"count"`
}

// OrgOverviewResult represents the compact organization overview response.
type OrgOverviewResult struct {
	TreeVersion                   int64                 `json:"treeVersion"`
	OrgCode                       string                `json:"orgCode"`
	Departments                   []OrgDeptItem         `json:"departments"`
	DepartmentCounts              []OrgDepartmentCounts `json:"departmentCounts"`
	TreeMemberGroups              []OrgTreeMemberGroup  `json:"treeMemberGroups"`
	UserCount                     int64                 `json:"userCount"`
	OrgUserCount                  int64                 `json:"orgUserCount"`
	RecordCount                   int64                 `json:"recordCount"`
	MemberVisibility              string                `json:"memberVisibility"`
	CrossDepartmentProfileDetails bool                  `json:"crossDepartmentProfileDetails"`
	OrgTreeMemberCounts           bool                  `json:"orgTreeMemberCounts"`
}

// OrgMembershipsResult represents the full membership listing response.
type OrgMembershipsResult struct {
	TreeVersion int64           `json:"treeVersion"`
	Members     []OrgMemberItem `json:"members"`
}

// OrgUserPageQuery filters and paginates users for the admin organization editor.
type OrgUserPageQuery struct {
	Page                int64             `json:"page"`
	Search              string            `json:"search"`
	Scope               string            `json:"scope"`
	Department          string            `json:"department"`
	Include             []string          `json:"include"`
	Exclude             []string          `json:"exclude"`
	LeaderInclude       []string          `json:"leaderInclude"`
	LeaderExclude       []string          `json:"leaderExclude"`
	SearchDepartmentIDs []string          `json:"searchDepartmentIDs"`
	SearchDeptInclude   []string          `json:"searchDeptInclude"`
	SearchDeptExclude   []string          `json:"searchDeptExclude"`
	DraftTitles         map[string]string `json:"draftTitles"`
}

// OrgUserPageRow pairs a projected user item with their department membership edges.
type OrgUserPageRow struct {
	OrgUserItem
	Memberships []OrgMemberItem `json:"memberships"`
}

// OrgUserPageResult represents a paginated user query response.
type OrgUserPageResult struct {
	Rows     []OrgUserPageRow `json:"rows"`
	Page     int64            `json:"page"`
	PageSize int64            `json:"pageSize"`
	Total    int64            `json:"total"`
}

// OrgEmployeeRecordQuery filters and paginates employee history records.
type OrgEmployeeRecordQuery struct {
	UserID string
	Status string // "" | "active" | "removed"
	Search string
	Page   int64
}

// OrgEmployeeRecordPageResult represents a paginated employee record response.
type OrgEmployeeRecordPageResult struct {
	Rows     []OrgEmployeeRecordItem `json:"rows"`
	Page     int64                   `json:"page"`
	PageSize int64                   `json:"pageSize"`
	Total    int64                   `json:"total"`
}

func orgPageNumber(requested, total int64) int64 {
	last := (total + OrgPageSize - 1) / OrgPageSize
	return max(1, min(requested, last))
}

func toOrgUserItem(u *model.User, depts []string) OrgUserItem {
	if depts == nil {
		depts = []string{}
	}
	return OrgUserItem{
		UserID:         u.UserID,
		Account:        u.Account,
		Nickname:       u.Nickname,
		EmployeeNo:     u.EmployeeNo,
		Email:          u.Email,
		Phone:          u.Phone,
		JobTitle:       u.JobTitle,
		Signature:      u.Signature,
		PrimaryDeptIDs: depts,
		InOrgDirectory: len(depts) > 0,
		Status:         u.Status,
	}
}

func toOrgEmployeeRecordItem(rec *model.OrgEmployeeRecord) OrgEmployeeRecordItem {
	return OrgEmployeeRecordItem{
		RecordID:         rec.RecordID,
		OrgCode:          rec.OrgCode,
		EmployeeNo:       rec.EmployeeNo,
		UserID:           rec.UserID,
		Account:          rec.Account,
		Nickname:         rec.Nickname,
		JobTitle:         rec.JobTitle,
		DeptNames:        append([]string(nil), rec.DeptNames...),
		Status:           rec.Status,
		JoinedAtMs:       rec.JoinedAt,
		RemovedAtMs:      rec.RemovedAt,
		RemovedReason:    rec.RemovedReason,
		RemovedByAccount: rec.RemovedByAccount,
	}
}

// GetOrgOverview reads the compact organization tree, aggregated department/group counts, and settings.
func (r *OrgPageReader) GetOrgOverview(ctx context.Context) (*OrgOverviewResult, error) {
	if r == nil || r.contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	depts, version, err := r.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	deptList := make([]OrgDeptItem, 0, len(depts))
	deptIDs := make([]string, 0, len(depts))
	for _, d := range depts {
		deptIDs = append(deptIDs, d.DeptID)
		deptList = append(deptList, OrgDeptItem{
			DeptID:           d.DeptID,
			DeptCode:         d.DeptCode,
			Name:             d.Name,
			ParentID:         d.ParentID,
			AncestorPath:     d.AncestorPath,
			SortOrder:        d.SortOrder,
			MemberVisibility: model.NormalizeDeptMemberVisibility(d.MemberVisibility),
			Version:          d.Version,
		})
	}

	counts, err := r.members.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: bson.M{"dept_id": bson.M{"$in": deptIDs}}}},
		{{Key: "$facet", Value: bson.M{
			"direct": bson.A{bson.M{"$group": bson.M{
				"_id":     "$dept_id",
				"members": bson.M{"$sum": 1},
				"leaders": bson.M{"$sum": bson.M{"$cond": bson.A{"$is_leader", 1, 0}}},
			}}},
			// Users with the same department assignments contribute to exactly the same ancestors,
			// even after reparenting in the draft. Only send their count to the console.
			"groups": bson.A{
				bson.M{"$sort": bson.M{"dept_id": 1}},
				bson.M{"$group": bson.M{"_id": "$user_id", "deptIDs": bson.M{"$push": "$dept_id"}}},
				bson.M{"$group": bson.M{"_id": "$deptIDs", "count": bson.M{"$sum": 1}}},
			},
		}}},
	})
	if err != nil {
		return nil, errs.Wrap(err)
	}
	defer counts.Close(ctx)

	var summary struct {
		Direct []OrgDepartmentCounts `bson:"direct"`
		Groups []OrgTreeMemberGroup  `bson:"groups"`
	}
	if counts.Next(ctx) {
		if err := counts.Decode(&summary); err != nil {
			return nil, errs.Wrap(err)
		}
	}
	if err := counts.Err(); err != nil {
		return nil, errs.Wrap(err)
	}
	if summary.Direct == nil {
		summary.Direct = []OrgDepartmentCounts{}
	}
	if summary.Groups == nil {
		summary.Groups = []OrgTreeMemberGroup{}
	}

	userCount, err := r.users.CountDocuments(ctx, bson.M{"status": bson.M{"$ne": model.UserStatusDisabled}})
	if err != nil {
		return nil, errs.Wrap(err)
	}
	orgUsers, err := r.members.Distinct(ctx, "user_id", bson.M{"dept_id": bson.M{"$in": deptIDs}})
	if err != nil {
		return nil, errs.Wrap(err)
	}
	if orgUsers == nil {
		orgUsers = []any{}
	}
	orgUserCount, err := r.users.CountDocuments(ctx, bson.M{
		"status":  bson.M{"$ne": model.UserStatusDisabled},
		"user_id": bson.M{"$in": orgUsers},
	})
	if err != nil {
		return nil, errs.Wrap(err)
	}
	recordCount, err := r.records.CountDocuments(ctx, bson.M{}, options.Count().SetHint("_id_"))
	if err != nil {
		return nil, errs.Wrap(err)
	}

	var orgCode string
	if len(depts) > 0 {
		orgCode, err = r.contacts.GetOrgCode(ctx)
		if err != nil {
			return nil, err
		}
	}
	visibility, err := r.contacts.GetOrgMemberVisibility(ctx)
	if err != nil {
		return nil, err
	}
	details, err := r.contacts.GetCrossDepartmentProfileDetails(ctx)
	if err != nil {
		return nil, err
	}
	treeCounts, err := r.contacts.GetOrgTreeMemberCounts(ctx)
	if err != nil {
		return nil, err
	}

	return &OrgOverviewResult{
		TreeVersion:                   version,
		OrgCode:                       orgCode,
		Departments:                   deptList,
		DepartmentCounts:              summary.Direct,
		TreeMemberGroups:              summary.Groups,
		UserCount:                     userCount,
		OrgUserCount:                  orgUserCount,
		RecordCount:                   recordCount,
		MemberVisibility:              visibility,
		CrossDepartmentProfileDetails: details,
		OrgTreeMemberCounts:           treeCounts,
	}, nil
}

// GetOrgMemberships reads the authoritative tree version and all active department-user memberships.
func (r *OrgPageReader) GetOrgMemberships(ctx context.Context) (*OrgMembershipsResult, error) {
	if r == nil || r.contacts == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	depts, version, err := r.contacts.ListDepartments(ctx)
	if err != nil {
		return nil, err
	}
	links, err := r.contacts.ListAllDepartmentMembers(ctx)
	if err != nil {
		return nil, err
	}
	deptIDs := make(map[string]bool, len(depts))
	for _, dept := range depts {
		deptIDs[dept.DeptID] = true
	}
	rows := make([]OrgMemberItem, 0, len(links))
	for _, m := range links {
		if deptIDs[m.DeptID] {
			rows = append(rows, OrgMemberItem{
				DeptID:    m.DeptID,
				UserID:    m.UserID,
				IsLeader:  m.IsLeader,
				SortOrder: m.SortOrder,
			})
		}
	}
	return &OrgMembershipsResult{
		TreeVersion: version,
		Members:     rows,
	}, nil
}

func (r *OrgPageReader) matchingUserIDs(ctx context.Context, memberFilter bson.M, include, exclude []string) ([]string, error) {
	values, err := r.members.Distinct(ctx, "user_id", memberFilter)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	return mergeUserIDSet(values, include, exclude), nil
}

func mergeUserIDSet(values []any, include, exclude []string) []string {
	ids := make(map[string]bool, len(values)+len(include))
	for _, value := range values {
		if id, ok := value.(string); ok {
			ids[id] = true
		}
	}
	for _, id := range include {
		ids[id] = true
	}
	for _, id := range exclude {
		delete(ids, id)
	}
	result := make([]string, 0, len(ids))
	for id := range ids {
		result = append(result, id)
	}
	return result
}

func (r *OrgPageReader) userPageFilter(ctx context.Context, req OrgUserPageQuery) (bson.M, error) {
	var scopedIDs []string
	var hasScopedIDs bool
	if req.Department != "" || req.Scope == "in_org" || req.Scope == "external" || req.Scope == "candidates" {
		membershipFilter := bson.M{"dept_id": req.Department}
		if req.Department == "" {
			depts, err := r.departments.Distinct(ctx, "dept_id", bson.M{})
			if err != nil {
				return nil, errs.Wrap(err)
			}
			if depts == nil {
				depts = []any{}
			}
			membershipFilter["dept_id"] = bson.M{"$in": depts}
		}
		ids, err := r.matchingUserIDs(ctx, membershipFilter, req.Include, req.Exclude)
		if err != nil {
			return nil, err
		}
		scopedIDs = ids
		hasScopedIDs = true
	}

	var searchDeptUserIDs []string
	if len(req.SearchDepartmentIDs) > 0 || len(req.SearchDeptInclude) > 0 {
		deptIDs := req.SearchDepartmentIDs
		if deptIDs == nil {
			deptIDs = []string{}
		}
		ids, err := r.matchingUserIDs(ctx, bson.M{"dept_id": bson.M{"$in": deptIDs}}, req.SearchDeptInclude, req.SearchDeptExclude)
		if err != nil {
			return nil, err
		}
		searchDeptUserIDs = ids
	}

	return buildOrgUserPageFilter(req, scopedIDs, hasScopedIDs, searchDeptUserIDs), nil
}

func buildOrgUserPageFilter(req OrgUserPageQuery, scopedIDs []string, hasScopedIDs bool, searchDeptUserIDs []string) bson.M {
	filter := bson.M{"status": bson.M{"$ne": model.UserStatusDisabled}}
	if hasScopedIDs {
		if scopedIDs == nil {
			scopedIDs = []string{}
		}
		op := "$in"
		if req.Scope == "external" || req.Scope == "candidates" {
			op = "$nin"
		}
		filter["user_id"] = bson.M{op: scopedIDs}
	}
	if search := strings.TrimSpace(req.Search); search != "" {
		search = trimRunes(search, maxKeywordRunes)
		term := primitive.Regex{Pattern: regexp.QuoteMeta(search), Options: "i"}
		matches := bson.A{bson.M{"account": term}, bson.M{"nickname": term}, bson.M{"employee_no": term}}
		if req.Scope != "candidates" {
			title := bson.M{"job_title": term}
			if len(req.DraftTitles) > 0 {
				edited := make([]string, 0, len(req.DraftTitles))
				matching := make([]string, 0)
				for id, name := range req.DraftTitles {
					edited = append(edited, id)
					if strings.Contains(strings.ToLower(name), strings.ToLower(search)) {
						matching = append(matching, id)
					}
				}
				title["user_id"] = bson.M{"$nin": edited}
				matches = append(matches, bson.M{"user_id": bson.M{"$in": matching}})
			}
			matches = append(matches, title)
		}
		if len(req.SearchDepartmentIDs) > 0 || len(req.SearchDeptInclude) > 0 {
			if searchDeptUserIDs == nil {
				searchDeptUserIDs = []string{}
			}
			matches = append(matches, bson.M{"user_id": bson.M{"$in": searchDeptUserIDs}})
		}
		filter["$or"] = matches
	}
	return filter
}

// QueryOrgUsers returns a 100-row page of users and their memberships matching req.
func (r *OrgPageReader) QueryOrgUsers(ctx context.Context, req OrgUserPageQuery) (*OrgUserPageResult, error) {
	if r == nil || r.users == nil || r.members == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	filter, err := r.userPageFilter(ctx, req)
	if err != nil {
		return nil, err
	}
	total, err := r.users.CountDocuments(ctx, filter)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	page := orgPageNumber(req.Page, total)
	users, err := r.findUserPage(ctx, req, filter, page)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(users))
	for _, u := range users {
		ids = append(ids, u.UserID)
	}
	var links []model.UserDepartmentMember
	if len(ids) > 0 {
		links, err = findMany[model.UserDepartmentMember](ctx, r.members, bson.M{"user_id": bson.M{"$in": ids}}, options.Find().SetSort(bson.D{{Key: "dept_id", Value: 1}}))
		if err != nil {
			return nil, err
		}
	}
	byUser := make(map[string][]OrgMemberItem, len(users))
	for _, m := range links {
		byUser[m.UserID] = append(byUser[m.UserID], OrgMemberItem{
			DeptID:    m.DeptID,
			UserID:    m.UserID,
			IsLeader:  m.IsLeader,
			SortOrder: m.SortOrder,
		})
	}
	rows := make([]OrgUserPageRow, 0, len(users))
	for i := range users {
		u := &users[i]
		memberships := byUser[u.UserID]
		deptIDs := make([]string, 0, len(memberships))
		for _, m := range memberships {
			deptIDs = append(deptIDs, m.DeptID)
		}
		rows = append(rows, OrgUserPageRow{
			OrgUserItem: toOrgUserItem(u, deptIDs),
			Memberships: memberships,
		})
	}
	return &OrgUserPageResult{
		Rows:     rows,
		Page:     page,
		PageSize: OrgPageSize,
		Total:    total,
	}, nil
}

func (r *OrgPageReader) findUserPage(ctx context.Context, req OrgUserPageQuery, filter bson.M, page int64) ([]model.User, error) {
	projection := bson.M{"password": 0, "salt_value": 0, "search_tokens": 0}
	skip := (page - 1) * OrgPageSize
	if req.Scope != "department" {
		return findMany[model.User](ctx, r.users, filter, options.Find().
			SetSort(bson.D{{Key: "account", Value: 1}, {Key: "user_id", Value: 1}}).
			SetSkip(skip).SetLimit(OrgPageSize).SetProjection(projection))
	}
	leaders, err := r.matchingUserIDs(ctx, bson.M{"dept_id": req.Department, "is_leader": true}, req.LeaderInclude, req.LeaderExclude)
	if err != nil {
		return nil, err
	}
	nickname := bson.M{"$ifNull": bson.A{"$nickname", ""}}
	cursor, err := r.users.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$match", Value: filter}},
		{{Key: "$set", Value: bson.M{
			"leader":       bson.M{"$in": bson.A{"$user_id", leaders}},
			"display_name": bson.M{"$cond": bson.A{bson.M{"$eq": bson.A{nickname, ""}}, "$account", nickname}},
		}}},
		{{Key: "$sort", Value: bson.D{{Key: "leader", Value: -1}, {Key: "display_name", Value: 1}, {Key: "user_id", Value: 1}}}},
		{{Key: "$skip", Value: skip}},
		{{Key: "$limit", Value: OrgPageSize}},
		{{Key: "$project", Value: projection}},
	}, options.Aggregate().SetCollation(&options.Collation{Locale: "zh"}))
	if err != nil {
		return nil, errs.Wrap(err)
	}
	defer cursor.Close(ctx)

	rows := make([]model.User, 0)
	if err := cursor.All(ctx, &rows); err != nil {
		return nil, errs.Wrap(err)
	}
	return rows, nil
}

func buildOrgEmployeeRecordFilter(query OrgEmployeeRecordQuery) bson.M {
	filter := bson.M{}
	if userID := strings.TrimSpace(query.UserID); userID != "" {
		filter["user_id"] = userID
	}
	switch query.Status {
	case "active":
		filter["status"] = model.OrgEmployeeStatusActive
	case "removed":
		filter["status"] = model.OrgEmployeeStatusRemoved
	}
	if search := strings.TrimSpace(query.Search); search != "" {
		term := primitive.Regex{Pattern: regexp.QuoteMeta(trimRunes(search, maxKeywordRunes)), Options: "i"}
		filter["$or"] = bson.A{
			bson.M{"employee_no": term},
			bson.M{"nickname": term},
			bson.M{"account": term},
			bson.M{"job_title": term},
			bson.M{"dept_names": term},
			bson.M{"removed_reason": term},
		}
	}
	return filter
}

// GetOrgEmployeeRecords returns a 100-row page of employee history records matching query.
func (r *OrgPageReader) GetOrgEmployeeRecords(ctx context.Context, query OrgEmployeeRecordQuery) (*OrgEmployeeRecordPageResult, error) {
	if r == nil || r.records == nil {
		return nil, errs.ErrInternalServer.WrapMsg("organization reader unavailable")
	}
	filter := buildOrgEmployeeRecordFilter(query)
	total, err := r.records.CountDocuments(ctx, filter)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	page := orgPageNumber(query.Page, total)
	result, err := findMany[model.OrgEmployeeRecord](ctx, r.records, filter, options.Find().
		SetSort(bson.D{{Key: "updated_at", Value: -1}, {Key: "joined_at", Value: -1}, {Key: "record_id", Value: 1}}).
		SetSkip((page-1)*OrgPageSize).SetLimit(OrgPageSize))
	if err != nil {
		return nil, err
	}
	rows := make([]OrgEmployeeRecordItem, 0, len(result))
	for i := range result {
		rows = append(rows, toOrgEmployeeRecordItem(&result[i]))
	}
	return &OrgEmployeeRecordPageResult{
		Rows:     rows,
		Page:     page,
		PageSize: OrgPageSize,
		Total:    total,
	}, nil
}
