// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// Only these two ephemeral events have an unversioned predecessor.
// A new behavioral constraint requires a new major version.
type sessionFrame struct {
	Envelope
	Major        uint32   `json:"major"`
	Minor        uint32   `json:"minor"`
	Capabilities []string `json:"capabilities"`
	Required     []string `json:"requiredCapabilities"`
}

const (
	target = "targetSessionIDs"
	keep   = "keepSessionID"
	all    = "allSessions"
)

var invalidSession = errors.New("invalid or unsupported session event")

// Reject duplicate keys before encoding/json can overwrite a routing constraint.
func sessionObject(raw []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return nil, invalidSession
	}
	fields := map[string]json.RawMessage{}
	for d.More() {
		t, err := d.Token()
		key, ok := t.(string)
		if err != nil || !ok || fields[key] != nil {
			return nil, invalidSession
		}
		var value json.RawMessage
		if d.Decode(&value) != nil {
			return nil, invalidSession
		}
		fields[key] = value
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') {
		return nil, invalidSession
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, invalidSession
	}
	return fields, nil
}

func kickScope(k SessionKickedPayload) string {
	if len(k.TargetSessionIDs) > 0 {
		return target
	}
	if k.KeepSessionID != "" {
		return keep
	}
	return all
}

func decodeKick(raw []byte) (SessionKickedPayload, error) {
	var k SessionKickedPayload
	fields, err := sessionObject(raw)
	if err != nil || json.Unmarshal(raw, &k) != nil || strings.TrimSpace(k.Reason) == "" {
		return k, invalidSession
	}
	// Never ignore unknown audience restrictions. The current producer may
	// send both a target list and an excluded session, but they must not overlap.
	for name := range fields {
		switch name {
		case "reason":
			continue
		case keep:
			if strings.TrimSpace(k.KeepSessionID) == "" {
				return k, invalidSession
			}
		case target:
			if len(k.TargetSessionIDs) == 0 {
				return k, invalidSession
			}
			for _, id := range k.TargetSessionIDs {
				if strings.TrimSpace(id) == "" || id == k.KeepSessionID {
					return k, invalidSession
				}
			}
		default:
			return k, invalidSession
		}
	}
	return k, nil
}

func validCaps(f sessionFrame, scope string) bool {
	if f.Major != 1 || f.Capabilities == nil || f.Required == nil {
		return false
	}
	offered := map[string]bool{}
	for _, c := range f.Capabilities {
		if strings.TrimSpace(c) == "" || offered[c] {
			return false
		}
		offered[c] = true
	}
	if scope == "" {
		return len(f.Required) == 0
	}
	return len(f.Required) == 1 && f.Required[0] == scope && offered[scope]
}

// DecodeSessionEvent runs before fan-out and before scheduling any close.
func DecodeSessionEvent(raw []byte) (SessionKickedPayload, error) {
	var k SessionKickedPayload
	fields, err := sessionObject(raw)
	if err != nil {
		return k, err
	}
	var f sessionFrame
	if json.Unmarshal(raw, &f) != nil {
		return k, invalidSession
	}
	versioned := false
	for key := range fields {
		switch key {
		case "type", "timestampMs", "seq", "payload":
		case "major", "minor", "capabilities", "requiredCapabilities":
			versioned = true
		default:
			return k, invalidSession
		}
	}
	scope := ""
	switch f.Type {
	case TypeSessionKicked:
		k, err = decodeKick(f.Payload)
		if err != nil {
			return k, err
		}
		scope = kickScope(k)
	case TypeSessionDevicesChanged:
		payload, err := sessionObject(f.Payload)
		if err != nil {
			return k, err
		}
		for key := range payload {
			switch key {
			case "activeSessions", "trigger", "changedPlatform", "changedDeviceName":
			default:
				if !versioned {
					return k, invalidSession
				}
			}
		}
		// Legacy notices use these optional strings and an array of objects.
		for _, key := range []string{"trigger", "changedPlatform", "changedDeviceName"} {
			if v, ok := payload[key]; ok && (len(v) == 0 || v[0] != '"') {
				return k, invalidSession
			}
		}
		var sessions []json.RawMessage
		if json.Unmarshal(payload["activeSessions"], &sessions) != nil || sessions == nil {
			return k, invalidSession
		}
		for _, item := range sessions {
			if len(item) == 0 || item[0] != '{' {
				return k, invalidSession
			}
		}
	default:
		return k, invalidSession
	}
	if versioned && (fields["minor"] == nil || string(fields["minor"]) == "null" || !validCaps(f, scope)) {
		return k, invalidSession
	}
	return k, nil
}

func marshalEvent(env Envelope) ([]byte, error) {
	if !strings.HasPrefix(env.Type, "session.") {
		return json.Marshal(env)
	}
	f := sessionFrame{Envelope: env, Major: 1, Capabilities: []string{}, Required: []string{}}
	if env.Type == TypeSessionKicked {
		k, err := decodeKick(env.Payload)
		if err != nil {
			return nil, err
		}
		f.Capabilities = []string{target, keep, all}
		f.Required = []string{kickScope(k)}
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	if _, err = DecodeSessionEvent(raw); err != nil {
		return nil, err
	}
	return raw, nil
}

// KickNotice is already scoped to one socket. It contains no routing IDs
// and is never accepted as a broadcast by DecodeSessionEvent.
func KickNotice(reason string, ts int64) []byte {
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	raw, _ := json.Marshal(sessionFrame{
		Envelope:     Envelope{Type: TypeSessionKicked, TimestampMs: ts, Payload: payload},
		Major:        1,
		Capabilities: []string{},
		Required:     []string{},
	})
	return raw
}
