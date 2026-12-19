// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package meetingnotify

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type streamOperateGoldenCase struct {
	name       string
	camera     int // -1 absent, 0 false, 1 true
	microphone int // -1 absent, 0 false, 1 true
	unknown    bool
	wire       []byte
}

// 10 golden cases matching Cohavora client stream_operate.json expectations.
var streamOperateGoldenCases = []streamOperateGoldenCase{
	{
		name: "cam_absent_mic_absent", camera: -1, microphone: -1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 10, 10, 8, 10, 6, 109, 101, 109, 98, 101, 114},
	},
	{
		name: "cam_absent_mic_false", camera: -1, microphone: 0,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 12, 10, 10, 10, 6, 109, 101, 109, 98, 101, 114, 26, 0},
	},
	{
		name: "cam_absent_mic_true", camera: -1, microphone: 1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 14, 10, 12, 10, 6, 109, 101, 109, 98, 101, 114, 26, 2, 8, 1},
	},
	{
		name: "cam_false_mic_absent", camera: 0, microphone: -1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 12, 10, 10, 10, 6, 109, 101, 109, 98, 101, 114, 18, 0},
	},
	{
		name: "cam_false_mic_false", camera: 0, microphone: 0,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 14, 10, 12, 10, 6, 109, 101, 109, 98, 101, 114, 18, 0, 26, 0},
	},
	{
		name: "cam_false_mic_true", camera: 0, microphone: 1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 16, 10, 14, 10, 6, 109, 101, 109, 98, 101, 114, 18, 0, 26, 2, 8, 1},
	},
	{
		name: "cam_true_mic_absent", camera: 1, microphone: -1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 14, 10, 12, 10, 6, 109, 101, 109, 98, 101, 114, 18, 2, 8, 1},
	},
	{
		name: "cam_true_mic_false", camera: 1, microphone: 0,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 16, 10, 14, 10, 6, 109, 101, 109, 98, 101, 114, 18, 2, 8, 1, 26, 0},
	},
	{
		name: "cam_true_mic_true", camera: 1, microphone: 1,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 18, 10, 16, 10, 6, 109, 101, 109, 98, 101, 114, 18, 2, 8, 1, 26, 2, 8, 1},
	},
	{
		name: "cam_true_mic_false_unknown_99_7", camera: 1, microphone: 0, unknown: true,
		wire: []byte{10, 4, 104, 111, 115, 116, 18, 22, 10, 20, 10, 6, 109, 101, 109, 98, 101, 114, 18, 5, 8, 1, 152, 6, 7, 26, 0, 152, 6, 7, 152, 6, 7},
	},
}

func boolValueFromTriState(state int) *BoolValue {
	if state < 0 {
		return nil
	}
	return &BoolValue{Value: state == 1}
}

func assertUnknownVarintField(t *testing.T, msg protoreflect.Message, wantNum protowire.Number, wantVal uint64) {
	t.Helper()
	raw := msg.GetUnknown()
	if len(raw) == 0 {
		t.Fatalf("%s: expected unknown fields, got none", msg.Descriptor().FullName())
	}
	var found bool
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			t.Fatalf("invalid unknown tag: %v", protowire.ParseError(n))
		}
		raw = raw[n:]
		if typ != protowire.VarintType {
			m := protowire.ConsumeFieldValue(num, typ, raw)
			if m < 0 {
				t.Fatalf("invalid unknown field value: %v", protowire.ParseError(m))
			}
			raw = raw[m:]
			continue
		}
		v, m := protowire.ConsumeVarint(raw)
		if m < 0 {
			t.Fatalf("invalid unknown varint: %v", protowire.ParseError(m))
		}
		raw = raw[m:]
		if num == wantNum && v == wantVal {
			found = true
		}
	}
	if !found {
		t.Fatalf("%s: unknown field %d=%d not found", msg.Descriptor().FullName(), wantNum, wantVal)
	}
}

func TestStreamOperateGoldenBytes(t *testing.T) {
	for _, tc := range streamOperateGoldenCases {
		t.Run(tc.name, func(t *testing.T) {
			var decoded NotifyMeetingData
			if err := proto.Unmarshal(tc.wire, &decoded); err != nil {
				t.Fatalf("Unmarshal failed: %v", err)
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
			if got := op.GetCameraOnEntry(); (got != nil) != (tc.camera >= 0) {
				t.Fatalf("CameraOnEntry presence = %v, want %v", got != nil, tc.camera >= 0)
			} else if got != nil && got.GetValue() != (tc.camera == 1) {
				t.Fatalf("CameraOnEntry = %v, want %v", got.GetValue(), tc.camera == 1)
			}
			if got := op.GetMicrophoneOnEntry(); (got != nil) != (tc.microphone >= 0) {
				t.Fatalf("MicrophoneOnEntry presence = %v, want %v", got != nil, tc.microphone >= 0)
			} else if got != nil && got.GetValue() != (tc.microphone == 1) {
				t.Fatalf("MicrophoneOnEntry = %v, want %v", got.GetValue(), tc.microphone == 1)
			}

			if tc.unknown {
				assertUnknownVarintField(t, decoded.ProtoReflect(), 99, 7)
				assertUnknownVarintField(t, op.ProtoReflect(), 99, 7)
				assertUnknownVarintField(t, op.GetCameraOnEntry().ProtoReflect(), 99, 7)

				roundTrip, err := proto.Marshal(&decoded)
				if err != nil {
					t.Fatalf("Marshal round-trip failed: %v", err)
				}
				if !bytes.Equal(roundTrip, tc.wire) {
					t.Fatalf("round-trip mismatch:\ngot:  %v\nwant: %v", roundTrip, tc.wire)
				}
				var decodedAgain NotifyMeetingData
				if err := proto.Unmarshal(roundTrip, &decodedAgain); err != nil {
					t.Fatalf("Unmarshal round-trip failed: %v", err)
				}
				assertUnknownVarintField(t, decodedAgain.ProtoReflect(), 99, 7)
				assertUnknownVarintField(t, decodedAgain.GetStreamOperateData().GetOperation()[0].ProtoReflect(), 99, 7)
				assertUnknownVarintField(t, decodedAgain.GetStreamOperateData().GetOperation()[0].GetCameraOnEntry().ProtoReflect(), 99, 7)
				return
			}

			constructed := &NotifyMeetingData{
				OperatorUserID: "host",
				MessageType: &NotifyMeetingData_StreamOperateData{
					StreamOperateData: &StreamOperateData{
						Operation: []*UserOperationData{
							{
								UserID:            "member",
								CameraOnEntry:     boolValueFromTriState(tc.camera),
								MicrophoneOnEntry: boolValueFromTriState(tc.microphone),
							},
						},
					},
				},
			}
			encoded, err := proto.Marshal(constructed)
			if err != nil {
				t.Fatalf("Marshal failed: %v", err)
			}
			if !bytes.Equal(encoded, tc.wire) {
				t.Fatalf("encoded wire mismatch:\ngot:  %v\nwant: %v", encoded, tc.wire)
			}
		})
	}
}

func TestMeetingHostDataSkipsField1(t *testing.T) {
	msg := &NotifyMeetingData{
		OperatorUserID: "host-01",
		MessageType: &NotifyMeetingData_MeetingHostData{
			MeetingHostData: &MeetingHostData{
				OperatorNickname: "Alice",
				UserID:           "user-02",
				HostType:         "coHost",
			},
		},
	}
	wire, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	var hostPayload []byte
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
			hostPayload = v
			rem = rem[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, rem)
		if m < 0 {
			t.Fatalf("ConsumeFieldValue error: %v", protowire.ParseError(m))
		}
		rem = rem[m:]
	}
	if len(hostPayload) == 0 {
		t.Fatal("missing field 3 (MeetingHostData) on wire")
	}

	var seenTags []protowire.Number
	for len(hostPayload) > 0 {
		num, typ, n := protowire.ConsumeTag(hostPayload)
		if n < 0 {
			t.Fatalf("host ConsumeTag error: %v", protowire.ParseError(n))
		}
		if num == 1 {
			t.Fatal("MeetingHostData unexpectedly emitted field tag 1")
		}
		seenTags = append(seenTags, num)
		hostPayload = hostPayload[n:]
		m := protowire.ConsumeFieldValue(num, typ, hostPayload)
		if m < 0 {
			t.Fatalf("host ConsumeFieldValue error: %v", protowire.ParseError(m))
		}
		hostPayload = hostPayload[m:]
	}
	if len(seenTags) != 3 || seenTags[0] != 2 || seenTags[1] != 3 || seenTags[2] != 4 {
		t.Fatalf("MeetingHostData wire tags = %v, want [2 3 4]", seenTags)
	}

	var decoded NotifyMeetingData
	if err := proto.Unmarshal(wire, &decoded); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	got := decoded.GetMeetingHostData()
	if got == nil || got.GetOperatorNickname() != "Alice" || got.GetUserID() != "user-02" || got.GetHostType() != "coHost" {
		t.Fatalf("decoded MeetingHostData mismatch: %+v", got)
	}
}

func TestKickOffMeetingDataOptionalEnum(t *testing.T) {
	reasons := []*KickOffReason{
		nil,
		KickOffReason_DuplicatedLogin.Enum(),
		KickOffReason_Offline.Enum(),
		KickOffReason_Logout.Enum(),
	}

	for _, rc := range reasons {
		msg := &NotifyMeetingData{
			OperatorUserID: "host-01",
			MessageType: &NotifyMeetingData_KickOffMeetingData{
				KickOffMeetingData: &KickOffMeetingData{
					UserID:     "user-99",
					Nickname:   "Bob",
					ReasonCode: rc,
					Reason:     "removed by host",
				},
			},
		}
		wire, err := proto.Marshal(msg)
		if err != nil {
			t.Fatalf("Marshal failed: %v", err)
		}

		var decoded NotifyMeetingData
		if err := proto.Unmarshal(wire, &decoded); err != nil {
			t.Fatalf("Unmarshal failed: %v", err)
		}
		got := decoded.GetKickOffMeetingData()
		if got == nil {
			t.Fatal("decoded KickOffMeetingData is nil")
		}
		if (got.ReasonCode == nil) != (rc == nil) {
			t.Fatalf("ReasonCode presence mismatch: got nil=%v, want nil=%v", got.ReasonCode == nil, rc == nil)
		}
		if rc != nil && got.GetReasonCode() != *rc {
			t.Fatalf("ReasonCode = %v, want %v", got.GetReasonCode(), *rc)
		}
		if got.GetUserID() != "user-99" || got.GetNickname() != "Bob" || got.GetReason() != "removed by host" {
			t.Fatalf("decoded KickOffMeetingData fields mismatch: %+v", got)
		}
	}
}
