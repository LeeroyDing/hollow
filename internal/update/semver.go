package update

import (
	"fmt"
	"strconv"
	"strings"
)

// SemVer represents a parsed Semantic Version 2.0.0 (vMAJOR.MINOR.PATCH[-PRERELEASE]).
type SemVer struct {
	Raw   string
	Major int
	Minor int
	Patch int
	Pre   []string
}

// ParseSemVer parses a SemVer tag with optional leading "v" and optional "+build" metadata.
func ParseSemVer(raw string) (SemVer, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return SemVer{}, fmt.Errorf("empty version")
	}
	orig := s
	s = strings.TrimPrefix(s, "v")
	if idx := strings.IndexByte(s, '+'); idx >= 0 {
		s = s[:idx]
	}
	var pre []string
	if idx := strings.IndexByte(s, '-'); idx >= 0 {
		preStr := s[idx+1:]
		if preStr == "" {
			return SemVer{}, fmt.Errorf("invalid prerelease in %q", orig)
		}
		pre = strings.Split(preStr, ".")
		for _, p := range pre {
			if p == "" {
				return SemVer{}, fmt.Errorf("empty prerelease identifier in %q", orig)
			}
		}
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return SemVer{}, fmt.Errorf("invalid semver %q (expected vMAJOR.MINOR.PATCH)", orig)
	}
	maj, err := strconv.Atoi(parts[0])
	if err != nil || maj < 0 {
		return SemVer{}, fmt.Errorf("invalid major version in %q", orig)
	}
	min, err := strconv.Atoi(parts[1])
	if err != nil || min < 0 {
		return SemVer{}, fmt.Errorf("invalid minor version in %q", orig)
	}
	pat, err := strconv.Atoi(parts[2])
	if err != nil || pat < 0 {
		return SemVer{}, fmt.Errorf("invalid patch version in %q", orig)
	}
	norm := fmt.Sprintf("v%d.%d.%d", maj, min, pat)
	if len(pre) > 0 {
		norm += "-" + strings.Join(pre, ".")
	}
	return SemVer{Raw: norm, Major: maj, Minor: min, Patch: pat, Pre: pre}, nil
}

// Compare compares a and b according to SemVer 2.0.0 §11 (-1 if a < b, 0 if equal, +1 if a > b).
func (a SemVer) Compare(b SemVer) int {
	if a.Major != b.Major {
		return cmpInt(a.Major, b.Major)
	}
	if a.Minor != b.Minor {
		return cmpInt(a.Minor, b.Minor)
	}
	if a.Patch != b.Patch {
		return cmpInt(a.Patch, b.Patch)
	}
	if len(a.Pre) == 0 && len(b.Pre) == 0 {
		return 0
	}
	if len(a.Pre) == 0 {
		return 1 // release > prerelease
	}
	if len(b.Pre) == 0 {
		return -1
	}
	n := len(a.Pre)
	if len(b.Pre) < n {
		n = len(b.Pre)
	}
	for i := 0; i < n; i++ {
		if a.Pre[i] == b.Pre[i] {
			continue
		}
		ai, aErr := strconv.Atoi(a.Pre[i])
		bi, bErr := strconv.Atoi(b.Pre[i])
		switch {
		case aErr == nil && bErr == nil:
			return cmpInt(ai, bi)
		case aErr == nil:
			return -1 // numeric identifiers always have lower precedence than non-numeric
		case bErr == nil:
			return 1
		default:
			if a.Pre[i] < b.Pre[i] {
				return -1
			}
			return 1
		}
	}
	return cmpInt(len(a.Pre), len(b.Pre))
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// IsNewer returns true if latest is strictly newer than current.
// Unreleased dev builds (non-SemVer current) are considered older than any valid SemVer latest.
func IsNewer(current, latest string) bool {
	lv, err := ParseSemVer(latest)
	if err != nil {
		return false
	}
	cv, err := ParseSemVer(current)
	if err != nil {
		return true
	}
	return lv.Compare(cv) > 0
}
