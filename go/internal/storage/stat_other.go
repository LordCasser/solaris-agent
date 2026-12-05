//go:build !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !linux

package storage

import (
	"math/big"
	"os"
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
	t := info.ModTime()
	m := formatTimespecNS(t.Unix(), int64(t.Nanosecond()))
	return &m, nil
}
