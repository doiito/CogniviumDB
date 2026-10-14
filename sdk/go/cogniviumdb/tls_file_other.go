//go:build !linux

package cogniviumdb

import "os"

func openPrivate(path string) (*os.File, error) {
	return os.Open(path)
}
