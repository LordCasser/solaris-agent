//go:build darwin || freebsd || netbsd || openbsd || dragonfly

package server

import (
	"os"
	"syscall"
)

func fileTimestamps(info os.FileInfo) (mtimeNS, ctimeNS *string) {
	if info == nil {
		return nil, nil
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		m := formatUnixNano(int64(st.Mtimespec.Sec), int64(st.Mtimespec.Nsec))
		c := formatUnixNano(int64(st.Ctimespec.Sec), int64(st.Ctimespec.Nsec))
		return &m, &c
	}
	t := info.ModTime()
	m := formatUnixNano(t.Unix(), int64(t.Nanosecond()))
	return &m, nil
}
