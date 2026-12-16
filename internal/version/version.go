package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
)

// Overridden via -ldflags at build/release time:
//
//	-X github.com/wspl/hollow/internal/version.Version=v0.1.0
//	-X github.com/wspl/hollow/internal/version.Commit=abc1234
//	-X github.com/wspl/hollow/internal/version.Date=2026-12-17T03:00:00Z
var (
	Version = "dev"
	Commit  = ""
	Date    = ""
)

type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	Date      string `json:"date"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	Driver    string `json:"driver"`
}

func Current(driver string) Info {
	v, c, d := Version, Commit, Date
	if bi, ok := debug.ReadBuildInfo(); ok {
		if (v == "" || v == "dev") && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
			v = bi.Main.Version
		}
		var dirty bool
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				if c == "" && len(s.Value) >= 7 {
					c = s.Value[:7]
				}
			case "vcs.time":
				if d == "" {
					d = s.Value
				}
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
		if Commit == "" && dirty && c != "" && !strings.HasSuffix(c, "-dirty") {
			c += "-dirty"
		}
	}
	if v == "" {
		v = "dev"
	}
	if c == "" {
		c = "unknown"
	}
	if d == "" {
		d = "unknown"
	}
	if driver == "" {
		driver = "unknown"
	}
	return Info{
		Version:   v,
		Commit:    c,
		Date:      d,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
		Driver:    driver,
	}
}

func (i Info) String() string {
	return fmt.Sprintf("hollow %s (commit %s, built %s, %s/%s, %s, driver=%s)",
		i.Version, i.Commit, i.Date, i.OS, i.Arch, i.GoVersion, i.Driver)
}
