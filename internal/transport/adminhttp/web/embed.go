// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

// Package web embeds the static organization administration console assets.
package web

import (
	"embed"
	"io/fs"
)

//go:embed index.html app.css locale.js app.js
var embeddedFiles embed.FS

// StaticFS returns the embedded read-only filesystem containing the admin console web UI.
func StaticFS() fs.FS {
	return embeddedFiles
}
