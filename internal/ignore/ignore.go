package ignore

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
)

// DefaultPatterns excludes rebuildable build artifacts and OS noise from offload/upload.
var DefaultPatterns = []string{
	"target",
	"node_modules",
	"DerivedData",
	"Intermediate",
	".gradle",
	".build",
	"__pycache__",
	".venv",
	".DS_Store",
	"Thumbs.db",
	"*.tmp",
	"*.swp",
}

type Matcher struct {
	patterns []string
}

func New(extra []string) *Matcher {
	p := make([]string, 0, len(DefaultPatterns)+len(extra))
	p = append(p, DefaultPatterns...)
	for _, x := range extra {
		x = strings.TrimSpace(x)
		if x != "" && !strings.HasPrefix(x, "#") {
			p = append(p, strings.TrimSuffix(x, "/"))
		}
	}
	return &Matcher{patterns: p}
}

// LoadFromDir loads DefaultPatterns plus any rules in <dir>/.hollowignore.
func LoadFromDir(dir string) *Matcher {
	var extra []string
	f, err := os.Open(filepath.Join(dir, ".hollowignore"))
	if err == nil {
		defer f.Close()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			extra = append(extra, line)
		}
	}
	return New(extra)
}

// Match returns true if entry name or relative path should be excluded.
func (m *Matcher) Match(name, relPath string) bool {
	if m == nil {
		return false
	}
	for _, pat := range m.patterns {
		if pat == name {
			return true
		}
		if ok, _ := filepath.Match(pat, name); ok {
			return true
		}
		if strings.Contains(pat, "/") {
			if ok, _ := filepath.Match(pat, filepath.ToSlash(relPath)); ok {
				return true
			}
		}
	}
	return false
}
