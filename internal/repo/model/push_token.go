// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

// PushDeviceToken represents a vendor push registration in `push_device_tokens`.
type PushDeviceToken struct {
	UserID      string `bson:"user_id" json:"userID"`
	DeviceID    string `bson:"device_id" json:"deviceID"`
	Platform    string `bson:"platform" json:"platform"` // android | ios | ohos
	Provider    string `bson:"provider" json:"provider"` // mipush | fcm | hms | oppo | vivo | honor | apns_voip | ohos_push | webhook
	Token       string `bson:"token" json:"token"`
	AppID       string `bson:"app_id,omitempty" json:"appID,omitempty"`
	Sandbox     bool   `bson:"sandbox,omitempty" json:"sandbox,omitempty"`
	UpdatedAtMs int64  `bson:"updated_at_ms" json:"updatedAtMs"`
}
