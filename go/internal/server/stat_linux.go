//go:build linux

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
		m := formatUnixNano(int64(st.Mtim.Sec), int64(st.Mtim.Nsec))
		c := formatUnixNano(int64(st.Ctim.Sec), int64(st.Ctim.Nsec))
		return &m, &c
	}
	t := info.ModTime()
	m := formatUnixNano(t.Unix(), int64(t.Nanosecond()))
	return &m, nil
}
