// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"regexp"

	"go.uber.org/zap"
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
