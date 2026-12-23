package dirsync

import "errors"

// errNoFileEvents means that this folder has to be scanned periodically: the platform or build has
// no event source, or the filesystem can change without this machine hearing about it.
var errNoFileEvents = errors.New("file events are not available")

// watchHandler receives what a directory watch reports. Paths are relative to the watched folder
// and use forward slashes. Calls come from one goroutine or thread at a time.
type watchHandler struct {
	// changed asks to look at rel again, with recursive at everything below it too. "" with
	// recursive means that events were lost and nothing is certain any more.
	changed func(rel string, recursive bool)
	// skip excludes a directory and everything below it, where that saves resources.
	skip func(rel string) bool
	// lost ends the watch: no further events will come.
	lost func(err error)
}
