//go:build linux

package storage

import (
	"math/big"
	"os"
	"syscall"
)

var billion = big.NewInt(1_000_000_000)

func formatTimespecNS(sec, nsec int64) string {
	v := new(big.Int).SetInt64(sec)
	v.Mul(v, billion)
	v.Add(v, new(big.Int).SetInt64(nsec))
	return v.String()
}

func fileTimestamps(info os.FileInfo) (mtimeNS, ctimeNS *string) {
	if info == nil {
		return nil, nil
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		m := formatTimespecNS(int64(st.Mtim.Sec), int64(st.Mtim.Nsec))
		c := formatTimespecNS(int64(st.Ctim.Sec), int64(st.Ctim.Nsec))
		return &m, &c
	}
	m := formatTimespecNS(info.ModTime().Unix(), int64(info.ModTime().Nanosecond()))
	return &m, nil
}
