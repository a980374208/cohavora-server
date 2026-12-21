// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package xlsx

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/xuri/excelize/v2"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

func buildXLSXBytes(t *testing.T, build func(*excelize.File) error) *bytes.Reader {
	t.Helper()
	f := excelize.NewFile()
	defer func() {
		_ = f.Close()
	}()
	if err := build(f); err != nil {
		t.Fatalf("build xlsx failed: %v", err)
	}
	buf, err := f.WriteToBuffer()
	if err != nil {
		t.Fatalf("write xlsx buffer failed: %v", err)
	}
	return bytes.NewReader(buf.Bytes())
}

func setRowValues(f *excelize.File, sheet string, rowIdx int, vals []any) error {
	for colIdx, v := range vals {
		cell, err := excelize.CoordinatesToCellName(colIdx+1, rowIdx)
		if err != nil {
			return err
		}
		if err := f.SetCellValue(sheet, cell, v); err != nil {
			return err
		}
	}
	return nil
}

func TestParseXLSXSheetSelectionUserPreferredOverSheet1(t *testing.T) {
	reader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := setRowValues(f, "Sheet1", 1, []any{"account", "nickname", "password"}); err != nil {
			return err
		}
		if err := setRowValues(f, "Sheet1", 2, []any{"from_sheet1", "Sheet1 User", "pass1234"}); err != nil {
			return err
		}
		if _, err := f.NewSheet("user"); err != nil {
			return err
		}
		if err := setRowValues(f, "user", 1, []any{"account", "nickname", "password"}); err != nil {
			return err
		}
		return setRowValues(f, "user", 2, []any{"from_user_sheet", "User Sheet", "pass5678"})
	})

	rows, err := ParseXLSX(reader, 0)
	if err != nil {
		t.Fatalf("ParseXLSX failed: %v", err)
	}
	if len(rows) != 1 || rows[0].Account != "from_user_sheet" || rows[0].Nickname != "User Sheet" {
		t.Fatalf("unexpected rows from user sheet: %+v", rows)
	}
}

func TestParseXLSXFallbackToSheet1AndFirstSheet(t *testing.T) {
	sheet1Reader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := setRowValues(f, "Sheet1", 1, []any{"account", "nickname", "password"}); err != nil {
			return err
		}
		return setRowValues(f, "Sheet1", 2, []any{"u_sheet1", "Sheet1", "secret12"})
	})
	rows, err := ParseXLSX(sheet1Reader, 0)
	if err != nil {
		t.Fatalf("ParseXLSX Sheet1 failed: %v", err)
	}
	if len(rows) != 1 || rows[0].Account != "u_sheet1" {
		t.Fatalf("unexpected Sheet1 rows: %+v", rows)
	}

	customSheetReader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := f.SetSheetName("Sheet1", "Employees"); err != nil {
			return err
		}
		if err := setRowValues(f, "Employees", 1, []any{"account", "nickname", "password"}); err != nil {
			return err
		}
		return setRowValues(f, "Employees", 2, []any{"u_custom", "Custom", "secret12"})
	})
	rows, err = ParseXLSX(customSheetReader, 0)
	if err != nil {
		t.Fatalf("ParseXLSX custom sheet failed: %v", err)
	}
	if len(rows) != 1 || rows[0].Account != "u_custom" {
		t.Fatalf("unexpected custom sheet rows: %+v", rows)
	}
}

func TestParseXLSXHeaderNormalizationAndBlankRows(t *testing.T) {
	reader := buildXLSXBytes(t, func(f *excelize.File) error {
		headers := []any{
			"\ufeff Account ",
			"NickName",
			"PASSWORD",
			"birth",
			"gender",
			"Email",
			"Phone",
			"employee_no",
			"JOB_TITLE",
			"Department",
			"IS_LEADER",
			"Signature",
			"Avatar_URL",
			"UnknownCol",
		}
		if err := setRowValues(f, "Sheet1", 1, headers); err != nil {
			return err
		}
		// Blank row 2 should be skipped.
		if err := setRowValues(f, "Sheet1", 2, []any{"   ", "", "  "}); err != nil {
			return err
		}
		if err := setRowValues(f, "Sheet1", 3, []any{
			" alice ",
			" Alice Chen ",
			"Passw0rd!",
			"1995-03-04",
			"F",
			" alice@example.com ",
			" 13800138000 ",
			" E00101 ",
			" 音视频架构师 ",
			" 研发中心/音视频组 ",
			" true ",
			" Keep building ",
			" https://cdn.example.com/a.png ",
			"ignored",
		}); err != nil {
			return err
		}
		// Blank row 4 should also be skipped.
		if err := setRowValues(f, "Sheet1", 4, []any{""}); err != nil {
			return err
		}
		return setRowValues(f, "Sheet1", 5, []any{
			"bob",
			"Bob",
			"Passw0rd2",
			"", "", "", "",
			"E00102",
			"QA",
			"研发中心/测试组",
			"1",
			"", "", "",
		})
	})

	rows, err := ParseXLSX(reader, 10)
	if err != nil {
		t.Fatalf("ParseXLSX failed: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}

	got0 := rows[0]
	if got0.Account != "alice" || got0.Nickname != "Alice Chen" || got0.Password != "Passw0rd!" ||
		got0.Birth != "1995-03-04" || got0.Gender != "F" || got0.Email != "alice@example.com" ||
		got0.Phone != "13800138000" || got0.EmployeeNo != "E00101" || got0.JobTitle != "音视频架构师" ||
		got0.Department != "研发中心/音视频组" || got0.IsLeader != "true" ||
		got0.Signature != "Keep building" || got0.AvatarURL != "https://cdn.example.com/a.png" {
		t.Fatalf("row[0] mismatch: %+v", got0)
	}

	got1 := rows[1]
	if got1.Account != "bob" || got1.IsLeader != "1" || got1.Department != "研发中心/测试组" {
		t.Fatalf("row[1] mismatch: %+v", got1)
	}
}

func TestParseXLSXCamelAndCompactHeaders(t *testing.T) {
	reader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := setRowValues(f, "Sheet1", 1, []any{
			"account", "nickname", "password", "employeeno", "jobtitle", "isleader", "avatarurl",
		}); err != nil {
			return err
		}
		return setRowValues(f, "Sheet1", 2, []any{
			"u1", "User 1", "secret12", "E00007", "Engineer", "1", "https://example.com/u1.png",
		})
	})

	rows, err := ParseXLSX(reader, 0)
	if err != nil {
		t.Fatalf("ParseXLSX failed: %v", err)
	}
	if len(rows) != 1 || rows[0].EmployeeNo != "E00007" || rows[0].JobTitle != "Engineer" ||
		rows[0].IsLeader != "1" || rows[0].AvatarURL != "https://example.com/u1.png" {
		t.Fatalf("unexpected row: %+v", rows)
	}
}

func TestParseXLSXMaxRowsGuard(t *testing.T) {
	reader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := setRowValues(f, "Sheet1", 1, []any{"account", "nickname", "password"}); err != nil {
			return err
		}
		for i := 1; i <= 4; i++ {
			if err := setRowValues(f, "Sheet1", i+1, []any{
				fmt.Sprintf("user_%d", i),
				fmt.Sprintf("User %d", i),
				"secret12",
			}); err != nil {
				return err
			}
		}
		return nil
	})

	if _, err := ParseXLSX(reader, 3); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError (%d) when exceeding maxRows, got: %v", errs.ArgsError, err)
	}

	if _, err := reader.Seek(0, 0); err != nil {
		t.Fatalf("seek failed: %v", err)
	}
	rows, err := ParseXLSX(reader, 4)
	if err != nil {
		t.Fatalf("expected exact maxRows=4 to succeed, got: %v", err)
	}
	if len(rows) != 4 {
		t.Fatalf("len(rows) = %d, want 4", len(rows))
	}
}

func TestParseXLSXErrors(t *testing.T) {
	if _, err := ParseXLSX(nil, 10); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError on nil reader, got %v", err)
	}
	if _, err := ParseXLSX(strings.NewReader("not-an-xlsx"), 10); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError on corrupt xlsx, got %v", err)
	}

	emptyReader := buildXLSXBytes(t, func(_ *excelize.File) error { return nil })
	if _, err := ParseXLSX(emptyReader, 10); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError on empty sheet, got %v", err)
	}
}

func TestParseXLSXUnzipSizeLimitRejected(t *testing.T) {
	reader := buildXLSXBytes(t, func(f *excelize.File) error {
		if err := setRowValues(f, "Sheet1", 1, []any{"account", "nickname", "password", "signature"}); err != nil {
			return err
		}
		large := strings.Repeat("A", 4096)
		for row := 2; row <= 25; row++ {
			if err := setRowValues(f, "Sheet1", row, []any{
				fmt.Sprintf("user_%d", row),
				fmt.Sprintf("User %d", row),
				"Pass1234",
				large,
			}); err != nil {
				return err
			}
		}
		return nil
	})

	_, err := ParseXLSXWithLimit(reader, 100, 1024)
	if !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError when uncompressed XLSX exceeds budget, got: %v", err)
	}
	if !strings.Contains(strings.ToLower(err.Error()), "uncompressed size exceeds limit") {
		t.Fatalf("expected sanitized unzip limit error message, got: %v", err)
	}
}

func TestParseJSON(t *testing.T) {
	payload := `[
		{
			"account": " alice ",
			"nickname": " Alice ",
			"password": "Passw0rd!",
			"employeeNo": "E00010",
			"jobTitle": "Lead",
			"department": "研发中心/音视频组",
			"isLeader": "true",
			"avatarURL": "https://cdn.example.com/1.png"
		},
		{
			"account": "bob",
			"nickname": "Bob",
			"password": "Passw0rd2",
			"isLeader": "1"
		}
	]`
	rows, err := ParseJSON(strings.NewReader(payload), 2)
	if err != nil {
		t.Fatalf("ParseJSON failed: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("len(rows) = %d, want 2", len(rows))
	}
	if rows[0].Account != "alice" || rows[0].Nickname != "Alice" || rows[0].EmployeeNo != "E00010" ||
		rows[0].Department != "研发中心/音视频组" || rows[0].IsLeader != "true" {
		t.Fatalf("unexpected row[0]: %+v", rows[0])
	}

	// Exceeding maxRows returns ArgsError.
	if _, err := ParseJSON(strings.NewReader(payload), 1); !errs.IsCode(err, errs.ArgsError) {
		t.Fatalf("expected ArgsError when exceeding maxRows, got: %v", err)
	}

	// Empty array returns empty non-nil slice.
	emptyRows, err := ParseJSON(strings.NewReader("[]"), 0)
	if err != nil {
		t.Fatalf("ParseJSON empty array failed: %v", err)
	}
	if len(emptyRows) != 0 {
		t.Fatalf("len(emptyRows) = %d, want 0", len(emptyRows))
	}

	// Non-array or malformed JSON returns ArgsError.
	for _, bad := range []string{`{"account":"a"}`, `null`, `[{"account":"a"}] trailing`, ``} {
		if _, err := ParseJSON(strings.NewReader(bad), 10); !errs.IsCode(err, errs.ArgsError) {
			t.Fatalf("ParseJSON(%q) err=%v, want ArgsError", bad, err)
		}
	}
}
