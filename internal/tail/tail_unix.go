//go:build !windows

package tail

import (
	"io/fs"
	"os"
	"syscall"
)

func fileID(_ string, info fs.FileInfo) FileID {
	st := info.Sys().(*syscall.Stat_t)
	return FileID{Device: uint64(st.Dev), Inode: st.Ino} //nolint:unconvert // Dev is int32 on darwin
}

func openFile(name string) (*os.File, error) {
	return os.Open(name)
}

// unlinked is whether the open file has been deleted.
func unlinked(_ *os.File, info fs.FileInfo) bool {
	return info.Sys().(*syscall.Stat_t).Nlink == 0
}
