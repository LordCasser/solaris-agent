//go:build !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !linux

package server

import "os"

func fileTimestamps(info os.FileInfo) (mtimeNS, ctimeNS *string) {
	if info == nil {
		return nil, nil
	}
	t := info.ModTime()
	m := formatUnixNano(t.Unix(), int64(t.Nanosecond()))
	return &m, nil
}
