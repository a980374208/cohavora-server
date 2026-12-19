// SPDX-License-Identifier: Apache-2.0

package errs

import (
	"errors"
	"fmt"
	"strings"
)

// CodeError represents an error carrying a stable integer status code, a summary message, and optional details.
type CodeError interface {
	error
	Code() int
	Msg() string
	Detail() string
	WithDetail(detail string) CodeError
	Wrap(msg ...string) CodeError
	WrapMsg(msg string, kv ...any) CodeError
	Is(err error) bool
}

type codeError struct {
	code   int
	msg    string
	detail string
	cause  error
}

// NewCodeError constructs a new CodeError with the given integer code and message.
func NewCodeError(code int, msg string) CodeError {
	return &codeError{
		code: code,
		msg:  msg,
	}
}

func (e *codeError) Code() int {
	if e == nil {
		return NoError
	}
	return e.code
}

func (e *codeError) Msg() string {
	if e == nil {
		return ""
	}
	return e.msg
}

func (e *codeError) Detail() string {
	if e == nil {
		return ""
	}
	return e.detail
}

func (e *codeError) Error() string {
	if e == nil {
		return ""
	}
	if e.detail == "" {
		return fmt.Sprintf("%d %s", e.code, e.msg)
	}
	return fmt.Sprintf("%d %s: %s", e.code, e.msg, e.detail)
}

func (e *codeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *codeError) WithDetail(detail string) CodeError {
	if e == nil {
		return nil
	}
	return &codeError{
		code:   e.code,
		msg:    e.msg,
		detail: detail,
		cause:  e.cause,
	}
}

func (e *codeError) Wrap(msg ...string) CodeError {
	if e == nil {
		return nil
	}
	detail := e.detail
	if len(msg) > 0 {
		joined := strings.Join(msg, ", ")
		if detail != "" && joined != "" {
			detail = joined + "; " + detail
		} else if joined != "" {
			detail = joined
		}
	}
	return &codeError{
		code:   e.code,
		msg:    e.msg,
		detail: detail,
		cause:  e,
	}
}

func (e *codeError) WrapMsg(msg string, kv ...any) CodeError {
	if e == nil {
		return nil
	}
	formatted := formatMsgKV(msg, kv...)
	detail := e.detail
	if formatted != "" {
		if detail != "" {
			detail = formatted + "; " + detail
		} else {
			detail = formatted
		}
	}
	return &codeError{
		code:   e.code,
		msg:    e.msg,
		detail: detail,
		cause:  e,
	}
}

func (e *codeError) Is(err error) bool {
	if e == nil || err == nil {
		return e == nil && err == nil
	}
	var ce CodeError
	if errors.As(err, &ce) {
		return ce.Code() == e.code
	}
	return false
}

type wrappedError struct {
	err error
	msg string
}

func (w *wrappedError) Error() string {
	if w.msg == "" {
		return w.err.Error()
	}
	return w.msg + ": " + w.err.Error()
}

func (w *wrappedError) Unwrap() error {
	return w.err
}

// Wrap wraps a non-nil error while preserving any underlying CodeError in the chain.
func Wrap(err error) error {
	if err == nil {
		return nil
	}
	return &wrappedError{err: err}
}

// WrapMsg wraps a non-nil error with a message and optional key-value metadata.
func WrapMsg(err error, msg string, kv ...any) error {
	if err == nil {
		return nil
	}
	return &wrappedError{
		err: err,
		msg: formatMsgKV(msg, kv...),
	}
}

// Unwrap extracts the nearest CodeError in the error chain, or falls back to the root cause error.
func Unwrap(err error) error {
	if err == nil {
		return nil
	}
	var ce CodeError
	if errors.As(err, &ce) {
		return ce
	}
	cur := err
	for {
		next := errors.Unwrap(cur)
		if next == nil {
			return cur
		}
		cur = next
	}
}

// ExtractCode returns the numeric error code for err, NoError for nil, or UnknownCode if uncoded.
func ExtractCode(err error) int {
	if err == nil {
		return NoError
	}
	var ce CodeError
	if errors.As(err, &ce) {
		if ce.Code() == 0 {
			return UnknownCode
		}
		return ce.Code()
	}
	return UnknownCode
}

// IsCode reports whether err carries or resolves to the given integer error code.
func IsCode(err error, code int) bool {
	if err == nil {
		return code == NoError
	}
	return ExtractCode(err) == code
}

func formatMsgKV(msg string, kv ...any) string {
	if len(kv) == 0 {
		return msg
	}
	var b strings.Builder
	b.WriteString(msg)
	if msg != "" {
		b.WriteString(" (")
	}
	for i := 0; i < len(kv); i += 2 {
		if i > 0 {
			b.WriteString(", ")
		}
		if i+1 < len(kv) {
			fmt.Fprintf(&b, "%v=%v", kv[i], kv[i+1])
		} else {
			fmt.Fprintf(&b, "%v", kv[i])
		}
	}
	if msg != "" {
		b.WriteByte(')')
	}
	return b.String()
}
