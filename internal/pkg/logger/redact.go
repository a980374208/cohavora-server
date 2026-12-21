// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"fmt"
	"regexp"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	reBearerOrBasic = regexp.MustCompile(`(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]{8,}`)
	reJWT           = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`)
	reAPIKeyPrefix  = regexp.MustCompile(`\b(?:sk-|ghp_|glpat-|AKIA)[A-Za-z0-9_-]{12,}\b`)
	reURLUserInfo   = regexp.MustCompile(`(://)([^/@\s:]+:[^/@\s]+)@`)
	reSDPAttr       = regexp.MustCompile(`(?i)\b(a=ice-(?:pwd|ufrag):)([^\r\n\s]+)`)
	reJSONSecret    = regexp.MustCompile(`(?i)("(?:access_?token|refresh_?token|livekit_?token|token|password|passwd|pwd|secret|api_?key|client_?secret|authorization|x-cohavora-push-secret|sec-websocket-protocol|e2ee_?key|shared_?key|private_?key|meeting_?key|room_?key|passphrase|ice[_-]pwd|ufrag|pin|session_?id|cookie|set-cookie|jwt|credential)"\s*:\s*")([^"]*)(")`)
	reKVSecret      = regexp.MustCompile(`(?i)(^|[\s?&;,\[{(])((?:access_?token|refresh_?token|livekit_?token|token|password|passwd|pwd|secret|api_?key|client_?secret|authorization|x-cohavora-push-secret|sec-websocket-protocol|e2ee_?key|shared_?key|private_?key|meeting_?key|room_?key|passphrase|ice[_-]pwd|ufrag|pin|session_?id|cookie|set-cookie|jwt|credential))(\s*(?:=|:|%3D)\s*)([^\s&;,"'\]})]+)`)
)

// RedactText scrubs bearer/basic credentials, JWTs, API keys, URL userinfo, SDP ICE credentials,
// and sensitive JSON/query/header key-value pairs from free-form diagnostic text.
func RedactText(raw string) string {
	if raw == "" {
		return ""
	}
	out := raw
	out = reURLUserInfo.ReplaceAllString(out, "${1}[REDACTED]@")
	out = reBearerOrBasic.ReplaceAllString(out, "${1} [REDACTED]")
	out = reJWT.ReplaceAllString(out, "[REDACTED]")
	out = reAPIKeyPrefix.ReplaceAllString(out, "[REDACTED]")
	out = reSDPAttr.ReplaceAllString(out, "${1}[REDACTED]")
	out = reJSONSecret.ReplaceAllString(out, `${1}[REDACTED]${3}`)
	out = reKVSecret.ReplaceAllString(out, "${1}${2}${3}[REDACTED]")
	return out
}

// SafeError returns a zap field with a redacted error message, or zap.Skip() when err is nil.
func SafeError(err error) zap.Field {
	if err == nil {
		return zap.Skip()
	}
	return zap.String("error", RedactText(err.Error()))
}

func isDiagnosticFieldKey(key string) bool {
	switch key {
	case "error", "err", "panic", "stack", "stacktrace":
		return true
	default:
		return false
	}
}

func redactField(f zapcore.Field) (zapcore.Field, bool) {
	switch f.Type {
	case zapcore.ErrorType:
		err, ok := f.Interface.(error)
		if !ok || err == nil {
			return f, false
		}
		// Convert to StringType so zapcore does not also emit an unredacted errorVerbose field.
		return zapcore.Field{
			Key:    f.Key,
			Type:   zapcore.StringType,
			String: RedactText(err.Error()),
		}, true
	case zapcore.StringType:
		if !isDiagnosticFieldKey(f.Key) || f.String == "" {
			return f, false
		}
		redacted := RedactText(f.String)
		if redacted == f.String {
			return f, false
		}
		f.String = redacted
		return f, true
	case zapcore.StringerType:
		if !isDiagnosticFieldKey(f.Key) {
			return f, false
		}
		s, ok := f.Interface.(fmt.Stringer)
		if !ok || s == nil {
			return f, false
		}
		raw := s.String()
		redacted := RedactText(raw)
		if redacted == raw {
			return f, false
		}
		return zapcore.Field{
			Key:    f.Key,
			Type:   zapcore.StringType,
			String: redacted,
		}, true
	default:
		return f, false
	}
}

func redactFields(fields []zapcore.Field) []zapcore.Field {
	if len(fields) == 0 {
		return fields
	}
	var copied []zapcore.Field
	for i, f := range fields {
		if rf, changed := redactField(f); changed {
			if copied == nil {
				copied = make([]zapcore.Field, len(fields))
				copy(copied, fields)
			}
			copied[i] = rf
		}
	}
	if copied != nil {
		return copied
	}
	return fields
}

type redactingCore struct {
	zapcore.Core
}

func wrapRedactingCore(base zapcore.Core) zapcore.Core {
	if base == nil {
		return nil
	}
	return &redactingCore{Core: base}
}

func (c *redactingCore) With(fields []zapcore.Field) zapcore.Core {
	return &redactingCore{Core: c.Core.With(redactFields(fields))}
}

func (c *redactingCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *redactingCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	if ent.Stack != "" {
		ent.Stack = RedactText(ent.Stack)
	}
	return c.Core.Write(ent, redactFields(fields))
}
