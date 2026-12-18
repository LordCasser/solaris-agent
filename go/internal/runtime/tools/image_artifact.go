package tools

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// InlineImageBytes is the 8 KiB raw binary threshold below or at which images remain
	// inline Base64; larger images offload atomically to `<artifactsDir>/<sha256>.bin`.
	InlineImageBytes = 8_192

	// MaxImageBytes is the hard 20 MiB per-image raw binary ceiling.
	MaxImageBytes = 20_971_520

	// Pre-bound Base64 input length (20 MiB * 4 / 3 + whitespace margin) to reject huge payloads fast.
	maxImageBase64InputBytes = (MaxImageBytes/3+2)*4 + 4_096
)

// AllowedImageMediaTypes is the closed list of supported multimodal image MIME types.
var AllowedImageMediaTypes = records.ImageMediaTypes

// ValidatedImage holds a fully validated image payload with verified magic bytes,
// extracted pixel dimensions, canonical Base64, and SHA-256 digest.
type ValidatedImage struct {
	MediaType       string
	RawBytes        []byte
	CanonicalBase64 string
	SHA256          string
	Width           int
	Height          int
}

func invalidImageError() error {
	return errors.NewService("invalid-image", 400, "", nil)
}

// VerifyImageHeader inspects raw image bytes for the magic signature matching mediaType
// (`image/png`, `image/jpeg`, `image/webp`, `image/gif`) and extracts non-zero `(width, height)`
// pixel dimensions used by vision token estimation. Returns `400 invalid-image` on mismatch,
// truncation, or zero dimensions.
func VerifyImageHeader(mediaType string, raw []byte) (width, height int, err error) {
	switch mediaType {
	case "image/png":
		if len(raw) < 24 ||
			!bytes.Equal(raw[0:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) ||
			!bytes.Equal(raw[12:16], []byte("IHDR")) {
			return 0, 0, invalidImageError()
		}
		w := binary.BigEndian.Uint32(raw[16:20])
		h := binary.BigEndian.Uint32(raw[20:24])
		if w == 0 || h == 0 {
			return 0, 0, invalidImageError()
		}
		return int(w), int(h), nil

	case "image/gif":
		if len(raw) < 10 ||
			(!bytes.Equal(raw[0:6], []byte("GIF87a")) && !bytes.Equal(raw[0:6], []byte("GIF89a"))) {
			return 0, 0, invalidImageError()
		}
		w := binary.LittleEndian.Uint16(raw[6:8])
		h := binary.LittleEndian.Uint16(raw[8:10])
		if w == 0 || h == 0 {
			return 0, 0, invalidImageError()
		}
		return int(w), int(h), nil

	case "image/jpeg":
		if len(raw) < 4 || raw[0] != 0xff || raw[1] != 0xd8 || raw[2] != 0xff {
			return 0, 0, invalidImageError()
		}
		pos := 2
		for pos+1 < len(raw) {
			if raw[pos] != 0xff {
				break
			}
			for pos < len(raw) && raw[pos] == 0xff {
				pos++
			}
			if pos >= len(raw) {
				break
			}
			marker := raw[pos]
			pos++
			// EOI (0xD9) or SOS (0xDA) ends header scanning.
			if marker == 0xd9 || marker == 0xda {
				break
			}
			// Standalone markers without payload length.
			if marker == 0x01 || (marker >= 0xd0 && marker <= 0xd8) {
				continue
			}
			if pos+2 > len(raw) {
				break
			}
			segLen := int(binary.BigEndian.Uint16(raw[pos : pos+2]))
			if segLen < 2 || pos+segLen > len(raw) {
				break
			}
			if isJPEGSOFMarker(marker) {
				if segLen < 7 {
					return 0, 0, invalidImageError()
				}
				h := binary.BigEndian.Uint16(raw[pos+3 : pos+5])
				w := binary.BigEndian.Uint16(raw[pos+5 : pos+7])
				if w == 0 || h == 0 {
					return 0, 0, invalidImageError()
				}
				return int(w), int(h), nil
			}
			pos += segLen
		}
		return 0, 0, invalidImageError()

	case "image/webp":
		if len(raw) < 16 || !bytes.Equal(raw[0:4], []byte("RIFF")) || !bytes.Equal(raw[8:12], []byte("WEBP")) {
			return 0, 0, invalidImageError()
		}
		switch string(raw[12:16]) {
		case "VP8 ":
			if len(raw) < 30 || raw[23] != 0x9d || raw[24] != 0x01 || raw[25] != 0x2a {
				return 0, 0, invalidImageError()
			}
			w := binary.LittleEndian.Uint16(raw[26:28]) & 0x3fff
			h := binary.LittleEndian.Uint16(raw[28:30]) & 0x3fff
			if w == 0 || h == 0 {
				return 0, 0, invalidImageError()
			}
			return int(w), int(h), nil

		case "VP8L":
			if len(raw) < 25 || raw[20] != 0x2f {
				return 0, 0, invalidImageError()
			}
			b0 := uint32(raw[21])
			b1 := uint32(raw[22])
			b2 := uint32(raw[23])
			b3 := uint32(raw[24])
			w := 1 + (((b1 & 0x3f) << 8) | b0)
			h := 1 + (((b3 & 0x0f) << 10) | (b2 << 2) | ((b1 & 0xc0) >> 6))
			return int(w), int(h), nil

		case "VP8X":
			if len(raw) < 30 {
				return 0, 0, invalidImageError()
			}
			w := 1 + (uint32(raw[24]) | uint32(raw[25])<<8 | uint32(raw[26])<<16)
			h := 1 + (uint32(raw[27]) | uint32(raw[28])<<8 | uint32(raw[29])<<16)
			return int(w), int(h), nil

		default:
			return 0, 0, invalidImageError()
		}

	default:
		return 0, 0, invalidImageError()
	}
}

func isJPEGSOFMarker(marker byte) bool {
	switch marker {
	case 0xc0, 0xc1, 0xc2, 0xc3,
		0xc5, 0xc6, 0xc7,
		0xc9, 0xca, 0xcb,
		0xcd, 0xce, 0xcf:
		return true
	default:
		return false
	}
}

// ValidateImagePart validates one typed definitions.ContentPart (`type: "image"`) without
// touching disk: enforces allowed MIME type, rejects URL/data-URI prefixes, enforces strict
// RFC 4648 padded Base64, enforces `1 B ..= 20 MiB` size bounds, and verifies header magic
// bytes + pixel dimensions.
func ValidateImagePart(part definitions.ContentPart) (*ValidatedImage, error) {
	if part.Type != "image" || part.Text != "" {
		return nil, invalidImageError()
	}
	if !records.IsValidImageMediaType(part.MediaType) {
		return nil, invalidImageError()
	}
	trimmed := strings.TrimSpace(part.Data)
	if trimmed == "" ||
		strings.HasPrefix(trimmed, "http://") ||
		strings.HasPrefix(trimmed, "https://") ||
		strings.HasPrefix(trimmed, "data:") ||
		len(part.Data) > maxImageBase64InputBytes {
		return nil, invalidImageError()
	}
	raw, err := util.StrictBase64Decode(part.Data)
	if err != nil || len(raw) == 0 || len(raw) > MaxImageBytes {
		return nil, invalidImageError()
	}
	w, h, err := VerifyImageHeader(part.MediaType, raw)
	if err != nil {
		return nil, err
	}
	return &ValidatedImage{
		MediaType:       part.MediaType,
		RawBytes:        raw,
		CanonicalBase64: base64.StdEncoding.EncodeToString(raw),
		SHA256:          util.SHA256Hex(raw),
		Width:           w,
		Height:          h,
	}, nil
}

// ValidateImagePartJSON strictly validates a raw JSON object matching ONLY
// `{"type": "image", "mediaType": ..., "data": ...}` (rejecting aliases such as
// `media_type`, `url`, `image_url`, or nested `source`).
func ValidateImagePartJSON(obj map[string]any) (*ValidatedImage, error) {
	if obj == nil {
		return nil, invalidImageError()
	}
	if err := util.OnlyKeys(obj, []string{"type", "mediaType", "data"}, "invalid-image"); err != nil {
		return nil, err
	}
	typ, okT := obj["type"].(string)
	mediaType, okM := obj["mediaType"].(string)
	data, okD := obj["data"].(string)
	if !okT || !okM || !okD {
		return nil, invalidImageError()
	}
	return ValidateImagePart(definitions.ContentPart{
		Type:      typ,
		MediaType: mediaType,
		Data:      data,
	})
}

// PersistImagePart validates part and materializes a durable records.StoredMessagePart:
// images <= InlineImageBytes (8 KiB) remain inline Base64 with sha256; images > 8 KiB
// offload atomically (lock-free) via storage.WriteVerifiedArtifact to `<artifactsDir>/<sha256>.bin`.
func PersistImagePart(artifactsDir string, part definitions.ContentPart) (records.StoredMessagePart, error) {
	img, err := ValidateImagePart(part)
	if err != nil {
		return records.StoredMessagePart{}, err
	}
	return StoreValidatedImage(artifactsDir, img)
}

// StoreValidatedImage persists an already-validated image inline (<= 8 KiB) or to
// `<artifactsDir>/<sha256>.bin` (> 8 KiB).
func StoreValidatedImage(artifactsDir string, img *ValidatedImage) (records.StoredMessagePart, error) {
	if img == nil {
		return records.StoredMessagePart{}, invalidImageError()
	}
	out := records.StoredMessagePart{
		Type:      "image",
		MediaType: img.MediaType,
		Bytes:     uint64(len(img.RawBytes)),
		Width:     img.Width,
		Height:    img.Height,
	}
	if len(img.RawBytes) <= InlineImageBytes {
		out.SHA256 = img.SHA256
		out.Data = img.CanonicalBase64
		return out, nil
	}
	sha, err := storage.WriteVerifiedArtifact(artifactsDir, ".bin", img.RawBytes)
	if err != nil {
		return records.StoredMessagePart{}, err
	}
	out.ArtifactRef = sha
	return out, nil
}

// LoadStoredImageBase64 resolves canonical Base64 for a persisted image StoredMessagePart,
// verifying symlink absence, file length, and SHA-256 when hydrating from `<artifactsDir>/<sha256>.bin`.
func LoadStoredImageBase64(artifactsDir string, part records.StoredMessagePart) (string, error) {
	if part.Data != "" {
		return part.Data, nil
	}
	if !util.IsValidArtifactRef(part.ArtifactRef) {
		return "", errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": part.ArtifactRef})
	}
	raw, err := storage.ReadVerifiedArtifact(artifactsDir, part.ArtifactRef, ".bin")
	if err != nil {
		return "", err
	}
	if part.Bytes > 0 && uint64(len(raw)) != part.Bytes {
		return "", errors.NewService("artifact-unavailable", 503, "", map[string]any{"artifactRef": part.ArtifactRef})
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// OmittedImagePlaceholder returns the deterministic text placeholder used when projecting
// historical image blocks to a text-only model.
func OmittedImagePlaceholder(part records.StoredMessagePart) string {
	mediaType := part.MediaType
	if mediaType == "" {
		mediaType = "image/*"
	}
	fullRef := part.ArtifactRef
	if fullRef == "" {
		fullRef = part.SHA256
	}
	if fullRef == "" {
		fullRef = "inline"
	}
	shortRef := fullRef[:min(len(fullRef), 12)]
	return fmt.Sprintf(
		"[Image omitted: %s, %d bytes, ref=%s; active model does not support image input]",
		mediaType,
		part.Bytes,
		shortRef,
	)
}

// ModelSupportsImage reports whether modelEntry declares `"image"` in `inputModalities`.
func ModelSupportsImage(modelEntry map[string]any) bool {
	if modelEntry == nil {
		return false
	}
	switch mods := modelEntry["inputModalities"].(type) {
	case []any:
		for _, item := range mods {
			if s, ok := item.(string); ok && s == "image" {
				return true
			}
		}
	case []string:
		for _, s := range mods {
			if s == "image" {
				return true
			}
		}
	}
	return false
}
