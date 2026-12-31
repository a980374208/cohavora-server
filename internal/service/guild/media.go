// Copyright 2026 Cohavora Authors.
// SPDX-License-Identifier: Apache-2.0

package guild

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"strings"
	"time"

	"github.com/a980374208/cohavora-server/internal/dto"
	"github.com/a980374208/cohavora-server/internal/pkg/errs"
	"github.com/a980374208/cohavora-server/internal/pkg/urlguard"
	"github.com/a980374208/cohavora-server/internal/repo/model"
)

const (
	maxMediaBlobBytes       = 4 * 1024 * 1024 // 4 MiB
	maxImageDimension       = 8192
	maxImagePixels    int64 = 33_554_432 // 32 megapixels
)

var pngMagicBytes = []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}

func clampImageDimension(v int) int {
	if v < 0 {
		return 0
	}
	if v > maxImageDimension {
		return maxImageDimension
	}
	return v
}

func sniffAllowedImageMime(raw []byte) (string, bool) {
	if len(raw) >= 8 && bytes.Equal(raw[:8], pngMagicBytes) {
		return "image/png", true
	}
	if len(raw) >= 3 && raw[0] == 0xFF && raw[1] == 0xD8 && raw[2] == 0xFF {
		return "image/jpeg", true
	}
	if len(raw) >= 12 && string(raw[:4]) == "RIFF" && string(raw[8:12]) == "WEBP" {
		return "image/webp", true
	}
	if len(raw) >= 6 && (string(raw[:6]) == "GIF87a" || string(raw[:6]) == "GIF89a") {
		return "image/gif", true
	}
	return "", false
}

func parseWebPDimensions(raw []byte) (int, int, bool) {
	if len(raw) < 20 || string(raw[:4]) != "RIFF" || string(raw[8:12]) != "WEBP" {
		return 0, 0, false
	}
	switch string(raw[12:16]) {
	case "VP8 ":
		if len(raw) < 30 {
			return 0, 0, false
		}
		if (raw[20]&0x01) != 0 || raw[23] != 0x9d || raw[24] != 0x01 || raw[25] != 0x2a {
			return 0, 0, false
		}
		w := int(binary.LittleEndian.Uint16(raw[26:28]) & 0x3FFF)
		h := int(binary.LittleEndian.Uint16(raw[28:30]) & 0x3FFF)
		return w, h, true
	case "VP8L":
		if len(raw) < 25 || raw[20] != 0x2f {
			return 0, 0, false
		}
		bits := binary.LittleEndian.Uint32(raw[21:25])
		w := int(bits&0x3FFF) + 1
		h := int((bits>>14)&0x3FFF) + 1
		return w, h, true
	case "VP8X":
		if len(raw) < 30 {
			return 0, 0, false
		}
		w := int(uint32(raw[24])|uint32(raw[25])<<8|uint32(raw[26])<<16) + 1
		h := int(uint32(raw[27])|uint32(raw[28])<<8|uint32(raw[29])<<16) + 1
		return w, h, true
	default:
		return 0, 0, false
	}
}

func decodeImageDimensions(raw []byte, mimeType string) (int, int, error) {
	if mimeType == "image/webp" {
		w, h, ok := parseWebPDimensions(raw)
		if !ok {
			return 0, 0, errs.ErrArgs.WrapMsg("invalid or corrupted WebP image header")
		}
		return w, h, nil
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return 0, 0, errs.ErrArgs.WrapMsg("invalid or corrupted image header")
	}
	return cfg.Width, cfg.Height, nil
}

// UploadMedia validates, sniffs, and persists a base64-encoded image blob (PNG/JPEG/WebP/GIF, <= 4 MiB).
func (s *Service) UploadMedia(ctx context.Context, req *dto.UploadMediaReq) (*dto.UploadMediaResp, error) {
	if req == nil {
		return nil, errs.ErrArgs.WrapMsg("request is nil")
	}
	operatorID := strings.TrimSpace(req.OperatorUserID)
	if operatorID == "" {
		return nil, errs.ErrArgs.WrapMsg("operator userId is required")
	}
	b64 := strings.TrimSpace(req.DataBase64)
	if strings.HasPrefix(strings.ToLower(b64), "data:") {
		commaIdx := strings.IndexByte(b64, ',')
		if commaIdx <= 0 {
			return nil, errs.ErrArgs.WrapMsg("invalid data URI encoding")
		}
		header := strings.ToLower(strings.TrimSpace(b64[:commaIdx]))
		if !strings.HasPrefix(header, "data:image/") || !strings.HasSuffix(header, ";base64") {
			return nil, errs.ErrArgs.WrapMsg("unsupported media data URI")
		}
		b64 = strings.TrimSpace(b64[commaIdx+1:])
	}
	if b64 == "" {
		return nil, errs.ErrArgs.WrapMsg("dataBase64 is required")
	}
	const maxMediaBase64Chars = (maxMediaBlobBytes*4)/3 + (maxMediaBlobBytes / 16) + 64
	if len(b64) > maxMediaBase64Chars {
		return nil, errs.ErrArgs.WrapMsg("image payload size must be between 1 byte and 4 MiB")
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(b64)
		if err != nil {
			return nil, errs.ErrArgs.WrapMsg("invalid base64 image payload")
		}
	}
	if len(raw) < 1 || len(raw) > maxMediaBlobBytes {
		return nil, errs.ErrArgs.WrapMsg("image payload size must be between 1 byte and 4 MiB")
	}
	mimeType, ok := sniffAllowedImageMime(raw)
	if !ok {
		return nil, errs.ErrArgs.WrapMsg("unsupported image format; only PNG, JPEG, WebP, and GIF are allowed")
	}
	realW, realH, err := decodeImageDimensions(raw, mimeType)
	if err != nil {
		return nil, err
	}
	if realW <= 0 || realH <= 0 ||
		realW > maxImageDimension || realH > maxImageDimension ||
		int64(realW)*int64(realH) > maxImagePixels {
		return nil, errs.ErrArgs.WrapMsg("image dimensions exceed allowed safety limits")
	}

	mediaID := newPrefixedID("m_")
	blob := &model.MediaBlob{
		MediaID:     mediaID,
		OwnerUserID: operatorID,
		MimeType:    mimeType,
		SizeBytes:   int64(len(raw)),
		Width:       realW,
		Height:      realH,
		Data:        raw,
		CreatedAtMs: time.Now().UnixMilli(),
	}
	if err := s.guilds.SaveMediaBlob(ctx, blob); err != nil {
		return nil, err
	}
	return &dto.UploadMediaResp{
		MediaID:   mediaID,
		URL:       "/media/" + mediaID,
		MimeType:  mimeType,
		SizeBytes: blob.SizeBytes,
		Width:     realW,
		Height:    realH,
	}, nil
}

// GetMedia validates mediaID and loads the stored image blob.
func (s *Service) GetMedia(ctx context.Context, mediaID string) (*model.MediaBlob, error) {
	id := strings.TrimSpace(mediaID)
	if !urlguard.IsValidMediaID(id) {
		return nil, errs.ErrArgs.WrapMsg("invalid mediaId")
	}
	return s.guilds.GetMediaBlob(ctx, id)
}
