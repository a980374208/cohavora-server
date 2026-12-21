// SPDX-License-Identifier: Apache-2.0

package apiresp

import (
	"errors"
	"net/http"
	"reflect"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/a980374208/cohavora-server/internal/pkg/errs"
)

// Response represents the unified JSON envelope returned by public and admin HTTP handlers.
type Response struct {
	ErrCode int    `json:"errCode"`
	ErrMsg  string `json:"errMsg"`
	ErrDlt  string `json:"errDlt"`
	Data    any    `json:"data,omitempty"`
}

// Success builds a zero-error Response envelope, normalizing typed-nil pointers to untyped nil.
func Success(data any) Response {
	if isNilData(data) {
		data = nil
	}
	return Response{
		ErrCode: errs.NoError,
		Data:    data,
	}
}

var internalErrorDetailMarkers = []string{
	"mongo:",
	"mongodb",
	"redis:",
	"dial tcp",
	"dial unix",
	"connection refused",
	"i/o timeout",
	"e11000",
	"bson",
	"socket",
	"panic",
	"goroutine ",
	"runtime error:",
	"sql:",
	"x509:",
}

func isInternalErrorCode(code int) bool {
	switch code {
	case errs.ServerInternalError, errs.DatabaseError, errs.NetworkError, errs.UnknownCode:
		return true
	default:
		return false
	}
}

func sanitizeClientErrorDetail(detail string) string {
	trimmed := strings.TrimSpace(detail)
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range internalErrorDetailMarkers {
		if strings.Contains(lower, marker) {
			return ""
		}
	}
	return trimmed
}

// FromError converts an error into a Response envelope preserving safe business CodeError fields
// while redacting raw internal/driver error details from external HTTP clients.
func FromError(err error) Response {
	if err == nil {
		return Success(nil)
	}
	var ce errs.CodeError
	if errors.As(err, &ce) {
		code := ce.Code()
		if code == 0 {
			code = errs.UnknownCode
		}
		if isInternalErrorCode(code) {
			return Response{
				ErrCode: code,
				ErrMsg:  ce.Msg(),
				ErrDlt:  "",
			}
		}
		detail := ce.Detail()
		if detail == "" && err.Error() != ce.Error() {
			detail = err.Error()
		}
		return Response{
			ErrCode: code,
			ErrMsg:  ce.Msg(),
			ErrDlt:  sanitizeClientErrorDetail(detail),
		}
	}
	return Response{
		ErrCode: errs.ServerInternalError,
		ErrMsg:  "ServerInternalError",
		ErrDlt:  "",
	}
}

// GinSuccess writes a 200 OK JSON success envelope to the Gin response writer.
func GinSuccess(c *gin.Context, data any) {
	c.JSON(http.StatusOK, Success(data))
}

// GinError writes a 200 OK JSON error envelope derived from err to the Gin response writer.
func GinError(c *gin.Context, err error) {
	c.JSON(http.StatusOK, FromError(err))
}

func isNilData(data any) bool {
	if data == nil {
		return true
	}
	v := reflect.ValueOf(data)
	switch v.Kind() {
	case reflect.Ptr, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan:
		return v.IsNil()
	default:
		return false
	}
}
