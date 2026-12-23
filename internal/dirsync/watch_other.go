//go:build !linux && !windows && !(darwin && cgo)

package dirsync

import "io"

func watchDir(string, watchHandler) (io.Closer, error) { return nil, errNoFileEvents }

func hasExactName(string) bool { return true }
