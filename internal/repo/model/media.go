// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package model

// MediaBlob represents a persisted binary image upload stored in `media_blob`.
type MediaBlob struct {
	MediaID     string `bson:"media_id"`
	OwnerUserID string `bson:"owner_user_id"`
	MimeType    string `bson:"mime_type"`
	SizeBytes   int64  `bson:"size_bytes"`
	Width       int    `bson:"width"`
	Height      int    `bson:"height"`
	Data        []byte `bson:"data"`
	CreatedAtMs int64  `bson:"created_at_ms"`
}
