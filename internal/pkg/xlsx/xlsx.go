// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package xlsx provides streaming XLSX and JSON user-import parsers with bounded row limits.
package xlsx

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/xuri/excelize/v2"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

// DefaultMaxImportRows is the default upper bound on imported data rows when maxRows <= 0.
const DefaultMaxImportRows = 2000

// DefaultMaxUnzipBytes caps total uncompressed XLSX archive expansion (64 MiB vs excelize's 15.625 GiB default).
const DefaultMaxUnzipBytes int64 = 64 << 20

// DefaultMaxWorksheetXMLBytes caps in-memory XML expansion for a single XLSX part (16 MiB).
const DefaultMaxWorksheetXMLBytes int64 = 16 << 20

// ImportUserRow represents one user and optional organization assignment row from JSON or XLSX import.
type ImportUserRow struct {
	Account    string `json:"account"`
	Nickname   string `json:"nickname"`
	Password   string `json:"password"`
	Birth      string `json:"birth,omitempty"`
	Gender     string `json:"gender,omitempty"`
	Email      string `json:"email,omitempty"`
	Phone      string `json:"phone,omitempty"`
	EmployeeNo string `json:"employeeNo,omitempty"`
	JobTitle   string `json:"jobTitle,omitempty"`
	Department string `json:"department,omitempty"`
	IsLeader   string `json:"isLeader,omitempty"`
	Signature  string `json:"signature,omitempty"`
	AvatarURL  string `json:"avatarURL,omitempty"`
}

type columnBinding struct {
	index int
	set   func(*ImportUserRow, string)
}

var headerNormalizer = strings.NewReplacer("_", "", "-", "", " ", "", "\t", "")

var columnSetters = map[string]func(*ImportUserRow, string){
	"account":    func(r *ImportUserRow, v string) { r.Account = strings.TrimSpace(v) },
	"nickname":   func(r *ImportUserRow, v string) { r.Nickname = strings.TrimSpace(v) },
	"password":   func(r *ImportUserRow, v string) { r.Password = normalizePasswordCell(v) },
	"birth":      func(r *ImportUserRow, v string) { r.Birth = strings.TrimSpace(v) },
	"gender":     func(r *ImportUserRow, v string) { r.Gender = strings.TrimSpace(v) },
	"email":      func(r *ImportUserRow, v string) { r.Email = strings.TrimSpace(v) },
	"phone":      func(r *ImportUserRow, v string) { r.Phone = strings.TrimSpace(v) },
	"employeeno": func(r *ImportUserRow, v string) { r.EmployeeNo = strings.TrimSpace(v) },
	"jobtitle":   func(r *ImportUserRow, v string) { r.JobTitle = strings.TrimSpace(v) },
	"department": func(r *ImportUserRow, v string) { r.Department = strings.TrimSpace(v) },
	"isleader":   func(r *ImportUserRow, v string) { r.IsLeader = strings.TrimSpace(v) },
	"signature":  func(r *ImportUserRow, v string) { r.Signature = strings.TrimSpace(v) },
	"avatarurl":  func(r *ImportUserRow, v string) { r.AvatarURL = strings.TrimSpace(v) },
}

func resolveMaxRows(maxRows int) int {
	if maxRows <= 0 {
		return DefaultMaxImportRows
	}
	return maxRows
}

func normalizePasswordCell(v string) string {
	if strings.TrimSpace(v) == "" {
		return ""
	}
	return v
}

func normalizeHeaderKey(raw string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "\ufeff")
	return headerNormalizer.Replace(strings.ToLower(trimmed))
}

func pickSheetName(f *excelize.File) (string, error) {
	if idx, err := f.GetSheetIndex("user"); err == nil && idx >= 0 {
		return "user", nil
	}
	if idx, err := f.GetSheetIndex("Sheet1"); err == nil && idx >= 0 {
		return "Sheet1", nil
	}
	if first := f.GetSheetName(0); first != "" {
		return first, nil
	}
	return "", errs.ErrArgs.WrapMsg("xlsx workbook contains no sheets")
}

func isBlankRow(cols []string) bool {
	for _, cell := range cols {
		if strings.TrimSpace(cell) != "" {
			return false
		}
	}
	return true
}

func buildColumnBindings(header []string) []columnBinding {
	seen := make(map[string]struct{}, len(header))
	bindings := make([]columnBinding, 0, len(header))
	for i, raw := range header {
		key := normalizeHeaderKey(raw)
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		setter, ok := columnSetters[key]
		if !ok {
			continue
		}
		seen[key] = struct{}{}
		bindings = append(bindings, columnBinding{index: i, set: setter})
	}
	return bindings
}

func resolveMaxUnzipBytes(maxUnzipBytes int64) int64 {
	if maxUnzipBytes <= 0 {
		return DefaultMaxUnzipBytes
	}
	return maxUnzipBytes
}

func formatXLSXReadError(prefix string, err error) errs.CodeError {
	if err == nil {
		return errs.ErrArgs.WrapMsg(prefix)
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "unzip") && strings.Contains(lower, "limit") {
		return errs.ErrArgs.WrapMsg("xlsx uncompressed size exceeds limit")
	}
	if strings.Contains(lower, "not a valid zip") || strings.Contains(lower, "zip:") {
		return errs.ErrArgs.WrapMsg("invalid xlsx archive format")
	}
	return errs.ErrArgs.WrapMsg(prefix)
}

// ParseXLSX streams rows from an XLSX workbook using excelize.Rows without loading all cells into memory.
// It enforces DefaultMaxUnzipBytes and DefaultMaxWorksheetXMLBytes, prefers the "user" sheet, then "Sheet1",
// then the first sheet, skips empty rows, and rejects >maxRows data rows.
func ParseXLSX(r io.Reader, maxRows int) ([]ImportUserRow, error) {
	return ParseXLSXWithLimit(r, maxRows, DefaultMaxUnzipBytes)
}

// ParseXLSXWithLimit streams rows from an XLSX workbook while enforcing explicit row and unzip byte budgets.
func ParseXLSXWithLimit(r io.Reader, maxRows int, maxUnzipBytes int64) ([]ImportUserRow, error) {
	if r == nil {
		return nil, errs.ErrArgs.WrapMsg("xlsx reader is nil")
	}
	limit := resolveMaxRows(maxRows)
	unzipLimit := resolveMaxUnzipBytes(maxUnzipBytes)
	xmlLimit := DefaultMaxWorksheetXMLBytes
	if unzipLimit < xmlLimit {
		xmlLimit = unzipLimit
	}

	f, err := excelize.OpenReader(r, excelize.Options{
		UnzipSizeLimit:    unzipLimit,
		UnzipXMLSizeLimit: xmlLimit,
	})
	if err != nil {
		return nil, formatXLSXReadError("open xlsx failed", err)
	}
	defer func() {
		_ = f.Close()
	}()

	sheet, err := pickSheetName(f)
	if err != nil {
		return nil, err
	}

	rows, err := f.Rows(sheet)
	if err != nil {
		return nil, formatXLSXReadError("read xlsx sheet failed", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var (
		bindings    []columnBinding
		foundHeader bool
		result      = make([]ImportUserRow, 0)
	)
	for rows.Next() {
		cols, colErr := rows.Columns()
		if colErr != nil {
			return nil, formatXLSXReadError("read xlsx row failed", colErr)
		}
		if isBlankRow(cols) {
			continue
		}
		if !foundHeader {
			foundHeader = true
			bindings = buildColumnBindings(cols)
			if len(bindings) == 0 {
				return nil, errs.ErrArgs.WrapMsg("xlsx header row has no recognized user import columns")
			}
			continue
		}
		if len(result) >= limit {
			return nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("import exceeds max rows limit (%d)", limit))
		}
		var row ImportUserRow
		for _, b := range bindings {
			if b.index < len(cols) {
				b.set(&row, cols[b.index])
			}
		}
		result = append(result, row)
	}
	if err := rows.Error(); err != nil {
		return nil, formatXLSXReadError("stream xlsx rows failed", err)
	}
	if !foundHeader {
		return nil, errs.ErrArgs.WrapMsg("xlsx sheet is empty")
	}
	return result, nil
}

// ParseJSON decodes a JSON array of ImportUserRow records while enforcing maxRows.
func ParseJSON(r io.Reader, maxRows int) ([]ImportUserRow, error) {
	if r == nil {
		return nil, errs.ErrArgs.WrapMsg("json reader is nil")
	}
	limit := resolveMaxRows(maxRows)

	dec := json.NewDecoder(r)
	tok, err := dec.Token()
	if err != nil {
		return nil, errs.ErrArgs.WrapMsg("invalid json import payload: " + err.Error())
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return nil, errs.ErrArgs.WrapMsg("json import payload must be an array")
	}

	result := make([]ImportUserRow, 0)
	for dec.More() {
		if len(result) >= limit {
			return nil, errs.ErrArgs.WrapMsg(fmt.Sprintf("import exceeds max rows limit (%d)", limit))
		}
		var row ImportUserRow
		if err := dec.Decode(&row); err != nil {
			return nil, errs.ErrArgs.WrapMsg("decode json user row failed: " + err.Error())
		}
		normalizeRow(&row)
		result = append(result, row)
	}

	endTok, err := dec.Token()
	if err != nil {
		return nil, errs.ErrArgs.WrapMsg("malformed json array ending: " + err.Error())
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
		return nil, errs.ErrArgs.WrapMsg("json import payload must end with ']'")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errs.ErrArgs.WrapMsg("unexpected trailing data after json array")
	}
	return result, nil
}

func normalizeRow(r *ImportUserRow) {
	if r == nil {
		return
	}
	r.Account = strings.TrimSpace(r.Account)
	r.Nickname = strings.TrimSpace(r.Nickname)
	r.Password = normalizePasswordCell(r.Password)
	r.Birth = strings.TrimSpace(r.Birth)
	r.Gender = strings.TrimSpace(r.Gender)
	r.Email = strings.TrimSpace(r.Email)
	r.Phone = strings.TrimSpace(r.Phone)
	r.EmployeeNo = strings.TrimSpace(r.EmployeeNo)
	r.JobTitle = strings.TrimSpace(r.JobTitle)
	r.Department = strings.TrimSpace(r.Department)
	r.IsLeader = strings.TrimSpace(r.IsLeader)
	r.Signature = strings.TrimSpace(r.Signature)
	r.AvatarURL = strings.TrimSpace(r.AvatarURL)
}
