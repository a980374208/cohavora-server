// SPDX-License-Identifier: Apache-2.0

package apiresp

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

type samplePayload struct {
	UserID string `json:"userID"`
}

func TestSuccessOmitsTypedNilPointer(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/typed-nil", func(c *gin.Context) {
		var p *samplePayload
		GinSuccess(c, p)
	})
	r.GET("/untyped-nil", func(c *gin.Context) {
		GinSuccess(c, nil)
	})
	r.GET("/empty-slice", func(c *gin.Context) {
		GinSuccess(c, []string{})
	})
	r.GET("/value", func(c *gin.Context) {
		GinSuccess(c, &samplePayload{UserID: "u-1"})
	})

	for _, path := range []string{"/typed-nil", "/untyped-nil"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: expected HTTP 200, got %d", path, w.Code)
		}
		body := w.Body.String()
		if strings.Contains(body, `"data"`) {
			t.Fatalf("%s: expected data key omitted, got %s", path, body)
		}
		var raw map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		if raw["errCode"] != float64(0) {
			t.Fatalf("%s: unexpected errCode: %+v", path, raw)
		}
	}

	wSlice := httptest.NewRecorder()
	r.ServeHTTP(wSlice, httptest.NewRequest(http.MethodGet, "/empty-slice", nil))
	if !strings.Contains(wSlice.Body.String(), `"data":[]`) {
		t.Fatalf("expected non-nil empty slice to serialize as [], got %s", wSlice.Body.String())
	}

	wVal := httptest.NewRecorder()
	r.ServeHTTP(wVal, httptest.NewRequest(http.MethodGet, "/value", nil))
	if !strings.Contains(wVal.Body.String(), `"userID":"u-1"`) {
		t.Fatalf("expected payload field, got %s", wVal.Body.String())
	}
}

func TestGinErrorResponses(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/coded", func(c *gin.Context) {
		GinError(c, errs.ErrMeetingAuthCheck.WrapMsg("not host", "meetingID", "m1"))
	})
	r.GET("/wrapped-sentinel", func(c *gin.Context) {
		GinError(c, errs.WrapMsg(errs.ErrNoPermission, "missing scope"))
	})
	r.GET("/plain", func(c *gin.Context) {
		GinError(c, errors.New("unexpected io error"))
	})

	wCoded := httptest.NewRecorder()
	r.ServeHTTP(wCoded, httptest.NewRequest(http.MethodGet, "/coded", nil))
	if wCoded.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", wCoded.Code)
	}
	var codedResp Response
	if err := json.Unmarshal(wCoded.Body.Bytes(), &codedResp); err != nil {
		t.Fatal(err)
	}
	if codedResp.ErrCode != errs.MeetingAuthCheckError || codedResp.ErrMsg != "MeetingAuthCheckError" || !strings.Contains(codedResp.ErrDlt, "not host") {
		t.Fatalf("unexpected coded response: %+v", codedResp)
	}

	wWrapped := httptest.NewRecorder()
	r.ServeHTTP(wWrapped, httptest.NewRequest(http.MethodGet, "/wrapped-sentinel", nil))
	var wrappedResp Response
	if err := json.Unmarshal(wWrapped.Body.Bytes(), &wrappedResp); err != nil {
		t.Fatal(err)
	}
	if wrappedResp.ErrCode != errs.NoPermissionError || !strings.Contains(wrappedResp.ErrDlt, "missing scope") {
		t.Fatalf("unexpected wrapped sentinel response: %+v", wrappedResp)
	}

	wPlain := httptest.NewRecorder()
	r.ServeHTTP(wPlain, httptest.NewRequest(http.MethodGet, "/plain", nil))
	var plainResp Response
	if err := json.Unmarshal(wPlain.Body.Bytes(), &plainResp); err != nil {
		t.Fatal(err)
	}
	if plainResp.ErrCode != errs.ServerInternalError || plainResp.ErrDlt != "" {
		t.Fatalf("expected plain internal error detail redacted, got: %+v", plainResp)
	}
}

func TestFromErrorRedactsInternalAndDriverDetails(t *testing.T) {
	dbResp := FromError(errs.ErrDatabase.WrapMsg("mongo: E11000 duplicate key error collection: cohavora.users"))
	if dbResp.ErrCode != errs.DatabaseError || dbResp.ErrDlt != "" {
		t.Fatalf("expected DatabaseError detail redacted, got %+v", dbResp)
	}

	internalResp := FromError(errs.ErrInternalServer.WrapMsg("dial tcp 10.0.0.5:6379: connection refused"))
	if internalResp.ErrCode != errs.ServerInternalError || internalResp.ErrDlt != "" {
		t.Fatalf("expected ServerInternalError detail redacted, got %+v", internalResp)
	}

	leakedBiz := FromError(errs.ErrArgs.WrapMsg("redis: WRONGTYPE Operation against a key holding the wrong kind of value"))
	if leakedBiz.ErrCode != errs.ArgsError || leakedBiz.ErrDlt != "" {
		t.Fatalf("expected driver-marker business detail redacted, got %+v", leakedBiz)
	}

	safeBiz := FromError(errs.ErrArgs.WrapMsg("meeting password must be 4-64 characters"))
	if safeBiz.ErrCode != errs.ArgsError || !strings.Contains(safeBiz.ErrDlt, "meeting password must be 4-64 characters") {
		t.Fatalf("expected safe business detail preserved, got %+v", safeBiz)
	}
}
