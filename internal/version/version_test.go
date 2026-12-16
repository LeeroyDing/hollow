package version

import (
	"strings"
	"testing"
)

func TestCurrentAndString(t *testing.T) {
	origV, origC, origD := Version, Commit, Date
	defer func() {
		Version, Commit, Date = origV, origC, origD
	}()

	Version = "v0.1.0"
	Commit = "abc1234"
	Date = "2026-12-17T03:00:00Z"

	info := Current("cgofuse")
	if info.Version != "v0.1.0" || info.Commit != "abc1234" || info.Date != "2026-12-17T03:00:00Z" {
		t.Fatalf("unexpected info: %+v", info)
	}
	if info.Driver != "cgofuse" {
		t.Fatalf("unexpected driver: %q", info.Driver)
	}
	s := info.String()
	for _, want := range []string{"hollow v0.1.0", "commit abc1234", "built 2026-12-17T03:00:00Z", "driver=cgofuse"} {
		if !strings.Contains(s, want) {
			t.Fatalf("String()=%q missing %q", s, want)
		}
	}
}
