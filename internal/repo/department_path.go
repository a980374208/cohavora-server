// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package repo

import (
	"strings"
	"unicode/utf8"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

// DepartmentSiblingKey uses the snapshot editor's case-insensitive naming rule.
func DepartmentSiblingKey(parentID, name string) string {
	return parentID + "\x00" + strings.ToLower(strings.TrimSpace(name))
}

// DepartmentCatalog belongs to a single locked org write, including just one
// transaction attempt. A nil sibling entry means a legacy path is ambiguous.
type DepartmentCatalog struct {
	bySibling map[string]*model.OrgDepartment
	byID      map[string]*model.OrgDepartment
}

func NewDepartmentCatalog(depts []*model.OrgDepartment) *DepartmentCatalog {
	c := &DepartmentCatalog{
		bySibling: make(map[string]*model.OrgDepartment, len(depts)),
		byID:      make(map[string]*model.OrgDepartment, len(depts)),
	}
	for _, d := range depts {
		if d != nil && d.DeptID != "" {
			c.Add(d)
		}
	}
	return c
}

func (c *DepartmentCatalog) Add(d *model.OrgDepartment) {
	c.byID[d.DeptID] = d
	key := DepartmentSiblingKey(d.ParentID, d.Name)
	if prev, exists := c.bySibling[key]; exists && (prev == nil || prev.DeptID != d.DeptID) {
		c.bySibling[key] = nil
		return
	}
	c.bySibling[key] = d
}

func (c *DepartmentCatalog) ByID(id string) *model.OrgDepartment {
	return c.byID[id]
}

// Resolve returns the existing prefix and the trimmed names still to create.
// Validate the entire suffix before allowing any part of the path to be written.
func (c *DepartmentCatalog) Resolve(path string) (prefix []*model.OrgDepartment, missing []string, err error) {
	parentID := ""
	for _, raw := range strings.Split(path, "/") {
		name := strings.TrimSpace(raw)
		if name == "" {
			continue
		}
		if utf8.RuneCountInString(name) > 64 {
			return nil, nil, errs.ErrArgs.WrapMsg("department name must be 1..64 characters")
		}
		if len(missing) == 0 {
			if d, found := c.bySibling[DepartmentSiblingKey(parentID, name)]; found {
				if d == nil {
					return nil, nil, errs.ErrArgs.WrapMsg("ambiguous sibling department name")
				}
				prefix = append(prefix, d)
				parentID = d.DeptID
				continue
			}
		}
		missing = append(missing, name)
	}
	return prefix, missing, nil
}
