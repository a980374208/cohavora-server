// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package contract_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/a980374208/cohavora-server/internal/wire/meetingnotify"
)

type streamOperateGoldenRow struct {
	Camera     int   `json:"camera"`
	Microphone int   `json:"microphone"`
	Unknown    bool  `json:"unknown"`
	Wire       []int `json:"wire"`
}

func loadStreamOperateGoldenFixture(t *testing.T) []streamOperateGoldenRow {
	t.Helper()
	fixturePath := filepath.Join("..", "..", "docs", "specs", "fixtures", "stream_operate_golden.json")
	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("read golden fixture %s: %v", fixturePath, err)
	}
	var rows []streamOperateGoldenRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("unmarshal golden fixture %s: %v", fixturePath, err)
	}
	if len(rows) != 10 {
		t.Fatalf("golden fixture case count = %d, want 10", len(rows))
	}
	return rows
}

func intsToBytes(t *testing.T, ints []int) []byte {
	t.Helper()
	out := make([]byte, len(ints))
	for i, v := range ints {
		if v < 0 || v > 255 {
			t.Fatalf("wire byte[%d] = %d out of [0,255]", i, v)
		}
		out[i] = byte(v)
	}
	return out
}

func triStateBoolValue(state int) *meetingnotify.BoolValue {
	if state < 0 {
		return nil
	}
	return &meetingnotify.BoolValue{Value: state == 1}
}

func assertUnknownVarint(t *testing.T, msg protoreflect.Message, wantTag protowire.Number, wantVal uint64) {
	t.Helper()
	raw := msg.GetUnknown()
	if len(raw) == 0 {
		t.Fatalf("%s: expected unknown fields, got none", msg.Descriptor().FullName())
	}
	found := false
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			t.Fatalf("consume unknown tag: %v", protowire.ParseError(n))
		}
		raw = raw[n:]
		if typ == protowire.VarintType {
			val, m := protowire.ConsumeVarint(raw)
			if m < 0 {
				t.Fatalf("consume unknown varint: %v", protowire.ParseError(m))
			}
			raw = raw[m:]
			if num == wantTag && val == wantVal {
				found = true
			}
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, raw)
		if m < 0 {
			t.Fatalf("consume unknown field value: %v", protowire.ParseError(m))
		}
		raw = raw[m:]
	}
	if !found {
		t.Fatalf("%s: unknown varint tag %d=%d not found", msg.Descriptor().FullName(), wantTag, wantVal)
	}
}

func TestStreamOperateGoldenFixture(t *testing.T) {
	rows := loadStreamOperateGoldenFixture(t)
	marshalDet := proto.MarshalOptions{Deterministic: true}

	type combo struct{ cam, mic int }
	seenCombos := make(map[combo]bool, 9)
	unknownCount := 0

	for idx, row := range rows {
		wantWire := intsToBytes(t, row.Wire)
		t.Run(fmt.Sprintf("case_%d_cam_%d_mic_%d_unk_%v", idx, row.Camera, row.Microphone, row.Unknown), func(t *testing.T) {
			var decoded meetingnotify.NotifyMeetingData
			if err := proto.Unmarshal(wantWire, &decoded); err != nil {
				t.Fatalf("Unmarshal golden wire failed: %v", err)
			}
			if decoded.GetOperatorUserID() != "host" {
				t.Fatalf("OperatorUserID = %q, want %q", decoded.GetOperatorUserID(), "host")
			}
			stream := decoded.GetStreamOperateData()
			if stream == nil || len(stream.GetOperation()) != 1 {
				t.Fatalf("unexpected StreamOperateData: %+v", stream)
			}
			op := stream.GetOperation()[0]
			if op.GetUserID() != "member" {
				t.Fatalf("UserID = %q, want %q", op.GetUserID(), "member")
			}
			if cam := op.GetCameraOnEntry(); (cam != nil) != (row.Camera >= 0) {
				t.Fatalf("CameraOnEntry presence = %v, want %v", cam != nil, row.Camera >= 0)
			} else if cam != nil && cam.GetValue() != (row.Camera == 1) {
				t.Fatalf("CameraOnEntry = %v, want %v", cam.GetValue(), row.Camera == 1)
			}
			if mic := op.GetMicrophoneOnEntry(); (mic != nil) != (row.Microphone >= 0) {
				t.Fatalf("MicrophoneOnEntry presence = %v, want %v", mic != nil, row.Microphone >= 0)
			} else if mic != nil && mic.GetValue() != (row.Microphone == 1) {
				t.Fatalf("MicrophoneOnEntry = %v, want %v", mic.GetValue(), row.Microphone == 1)
			}

			if row.Unknown {
				if idx != 9 {
					t.Fatalf("unknown field fixture expected at index 9, found at %d", idx)
				}
				unknownCount++
				assertUnknownVarint(t, decoded.ProtoReflect(), 99, 7)
				assertUnknownVarint(t, op.ProtoReflect(), 99, 7)
				assertUnknownVarint(t, op.GetCameraOnEntry().ProtoReflect(), 99, 7)

				roundTrip, err := marshalDet.Marshal(&decoded)
				if err != nil {
					t.Fatalf("Deterministic Marshal round-trip failed: %v", err)
				}
				if !bytes.Equal(roundTrip, wantWire) {
					t.Fatalf("unknown-field round-trip mismatch:\ngot:  %v\nwant: %v", roundTrip, wantWire)
				}
				var redecoded meetingnotify.NotifyMeetingData
				if err := proto.Unmarshal(roundTrip, &redecoded); err != nil {
					t.Fatalf("re-unmarshal failed: %v", err)
				}
				assertUnknownVarint(t, redecoded.ProtoReflect(), 99, 7)
				assertUnknownVarint(t, redecoded.GetStreamOperateData().GetOperation()[0].ProtoReflect(), 99, 7)
				assertUnknownVarint(t, redecoded.GetStreamOperateData().GetOperation()[0].GetCameraOnEntry().ProtoReflect(), 99, 7)
				return
			}

			seenCombos[combo{row.Camera, row.Microphone}] = true
			constructed := &meetingnotify.NotifyMeetingData{
				OperatorUserID: "host",
				MessageType: &meetingnotify.NotifyMeetingData_StreamOperateData{
					StreamOperateData: &meetingnotify.StreamOperateData{
						Operation: []*meetingnotify.UserOperationData{
							{
								UserID:            "member",
								CameraOnEntry:     triStateBoolValue(row.Camera),
								MicrophoneOnEntry: triStateBoolValue(row.Microphone),
							},
						},
					},
				},
			}
			encoded, err := marshalDet.Marshal(constructed)
			if err != nil {
				t.Fatalf("Deterministic Marshal failed: %v", err)
			}
			if !bytes.Equal(encoded, wantWire) {
				t.Fatalf("deterministic wire mismatch:\ngot:  %v\nwant: %v", encoded, wantWire)
			}
		})
	}

	if len(seenCombos) != 9 || unknownCount != 1 {
		t.Fatalf("fixture coverage mismatch: combos=%d unknown=%d, want 9 combos + 1 unknown", len(seenCombos), unknownCount)
	}
}

func TestMeetingHostDataWireTags(t *testing.T) {
	var probe meetingnotify.MeetingHostData
	md := probe.ProtoReflect().Descriptor()
	if f1 := md.Fields().ByNumber(1); f1 != nil {
		t.Fatalf("MeetingHostData must not define field tag 1, found %q", f1.Name())
	}
	for num, wantName := range map[protowire.Number]string{
		2: "operatorNickname",
		3: "userID",
		4: "hostType",
	} {
		f := md.Fields().ByNumber(num)
		if f == nil || string(f.Name()) != wantName {
			t.Fatalf("MeetingHostData field %d = %v, want %q", num, f, wantName)
		}
	}

	msg := &meetingnotify.NotifyMeetingData{
		OperatorUserID: "host-01",
		MessageType: &meetingnotify.NotifyMeetingData_MeetingHostData{
			MeetingHostData: &meetingnotify.MeetingHostData{
				OperatorNickname: "Alice",
				UserID:           "member-02",
				HostType:         "coHost",
			},
		},
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		t.Fatalf("Marshal MeetingHostData failed: %v", err)
	}

	var hostBytes []byte
	rem := wire
	for len(rem) > 0 {
		num, typ, n := protowire.ConsumeTag(rem)
		if n < 0 {
			t.Fatalf("ConsumeTag error: %v", protowire.ParseError(n))
		}
		rem = rem[n:]
		if num == 3 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(rem)
			if m < 0 {
				t.Fatalf("ConsumeBytes error: %v", protowire.ParseError(m))
			}
			hostBytes = v
			rem = rem[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, rem)
		if m < 0 {
			t.Fatalf("ConsumeFieldValue error: %v", protowire.ParseError(m))
		}
		rem = rem[m:]
	}
	if len(hostBytes) == 0 {
		t.Fatal("missing field 3 (MeetingHostData) on wire")
	}

	var tags []protowire.Number
	for len(hostBytes) > 0 {
		num, typ, n := protowire.ConsumeTag(hostBytes)
		if n < 0 {
			t.Fatalf("host ConsumeTag error: %v", protowire.ParseError(n))
		}
		if num == 1 {
			t.Fatal("MeetingHostData emitted forbidden wire tag 1")
		}
		tags = append(tags, num)
		hostBytes = hostBytes[n:]
		m := protowire.ConsumeFieldValue(num, typ, hostBytes)
		if m < 0 {
			t.Fatalf("host ConsumeFieldValue error: %v", protowire.ParseError(m))
		}
		hostBytes = hostBytes[m:]
	}
	if len(tags) != 3 || tags[0] != 2 || tags[1] != 3 || tags[2] != 4 {
		t.Fatalf("MeetingHostData wire tags = %v, want [2 3 4]", tags)
	}

	var decoded meetingnotify.NotifyMeetingData
	if err := proto.Unmarshal(wire, &decoded); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	got := decoded.GetMeetingHostData()
	if got == nil || got.GetOperatorNickname() != "Alice" || got.GetUserID() != "member-02" || got.GetHostType() != "coHost" {
		t.Fatalf("decoded MeetingHostData mismatch: %+v", got)
	}
}

func TestKickOffMeetingDataReasonPresence(t *testing.T) {
	if meetingnotify.KickOffReason_DuplicatedLogin != 0 ||
		meetingnotify.KickOffReason_Offline != 1 ||
		meetingnotify.KickOffReason_Logout != 2 {
		t.Fatalf("unexpected KickOffReason values: %d %d %d",
			meetingnotify.KickOffReason_DuplicatedLogin,
			meetingnotify.KickOffReason_Offline,
			meetingnotify.KickOffReason_Logout)
	}

	cases := []struct {
		name       string
		reasonCode *meetingnotify.KickOffReason
	}{
		{name: "nil_reason_code", reasonCode: nil},
		{name: "duplicated_login_zero", reasonCode: meetingnotify.KickOffReason_DuplicatedLogin.Enum()},
		{name: "offline_one", reasonCode: meetingnotify.KickOffReason_Offline.Enum()},
		{name: "logout_two", reasonCode: meetingnotify.KickOffReason_Logout.Enum()},
	}

	marshalDet := proto.MarshalOptions{Deterministic: true}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := &meetingnotify.NotifyMeetingData{
				OperatorUserID: "host-01",
				MessageType: &meetingnotify.NotifyMeetingData_KickOffMeetingData{
					KickOffMeetingData: &meetingnotify.KickOffMeetingData{
						UserID:     "user-99",
						Nickname:   "Bob",
						ReasonCode: tc.reasonCode,
						Reason:     "session replaced",
					},
				},
			}
			wire, err := marshalDet.Marshal(msg)
			if err != nil {
				t.Fatalf("Marshal failed: %v", err)
			}

			// Verify wire presence of field tag 3 inside KickOffMeetingData (oneof tag 4).
			var kickBytes []byte
			rem := wire
			for len(rem) > 0 {
				num, typ, n := protowire.ConsumeTag(rem)
				if n < 0 {
					t.Fatalf("ConsumeTag error: %v", protowire.ParseError(n))
				}
				rem = rem[n:]
				if num == 4 && typ == protowire.BytesType {
					v, m := protowire.ConsumeBytes(rem)
					if m < 0 {
						t.Fatalf("ConsumeBytes error: %v", protowire.ParseError(m))
					}
					kickBytes = v
					rem = rem[m:]
					continue
				}
				m := protowire.ConsumeFieldValue(num, typ, rem)
				if m < 0 {
					t.Fatalf("ConsumeFieldValue error: %v", protowire.ParseError(m))
				}
				rem = rem[m:]
			}
			hasTag3 := false
			for len(kickBytes) > 0 {
				num, typ, n := protowire.ConsumeTag(kickBytes)
				if n < 0 {
					t.Fatalf("kick ConsumeTag error: %v", protowire.ParseError(n))
				}
				if num == 3 {
					hasTag3 = true
				}
				kickBytes = kickBytes[n:]
				m := protowire.ConsumeFieldValue(num, typ, kickBytes)
				if m < 0 {
					t.Fatalf("kick ConsumeFieldValue error: %v", protowire.ParseError(m))
				}
				kickBytes = kickBytes[m:]
			}
			if hasTag3 != (tc.reasonCode != nil) {
				t.Fatalf("wire tag 3 presence = %v, want %v", hasTag3, tc.reasonCode != nil)
			}

			var decoded meetingnotify.NotifyMeetingData
			if err := proto.Unmarshal(wire, &decoded); err != nil {
				t.Fatalf("Unmarshal failed: %v", err)
			}
			got := decoded.GetKickOffMeetingData()
			if got == nil {
				t.Fatal("decoded KickOffMeetingData is nil")
			}
			if (got.ReasonCode == nil) != (tc.reasonCode == nil) {
				t.Fatalf("ReasonCode nil mismatch: got %v, want %v", got.ReasonCode == nil, tc.reasonCode == nil)
			}
			if tc.reasonCode != nil && got.GetReasonCode() != *tc.reasonCode {
				t.Fatalf("ReasonCode = %v, want %v", got.GetReasonCode(), *tc.reasonCode)
			}
			if got.GetUserID() != "user-99" || got.GetNickname() != "Bob" || got.GetReason() != "session replaced" {
				t.Fatalf("KickOffMeetingData fields mismatch: %+v", got)
			}
		})
	}
}
