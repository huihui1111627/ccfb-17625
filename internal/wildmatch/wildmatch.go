// Package wildmatch implements the include/exclude path patterns used by the
// sync rules.
//
// A pattern matches the whole relative path (slash separated). Supported:
//
//   - any run of characters except '/'
//     **     any run of characters, including '/'
//     ?      one character except '/'
//     [abc]  a character class, [a-z] a range, [!abc] / [^abc] a negated class
//     \x     the literal character x
//
// A pattern that contains no slash is also tried against the final path
// element, so "*.tmp" excludes reports/raw.tmp, as a shell user expects.
package wildmatch

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Pattern is one compiled wildcard.
type Pattern struct {
	Raw      string
	re       *regexp.Regexp
	Anchored bool // true when Raw contains a slash
}

// Compile builds a Pattern.
func Compile(pat string) (*Pattern, error) {
	pat = strings.TrimSpace(pat)
	if pat == "" {
		return nil, errors.New("wildmatch: empty pattern")
	}
	expr, err := translate(pat)
	if err != nil {
		return nil, err
	}
	re, err := regexp.Compile("^(?s:" + expr + ")$")
	if err != nil {
		return nil, fmt.Errorf("wildmatch: pattern %q: %w", pat, err)
	}
	return &Pattern{Raw: pat, re: re, Anchored: strings.Contains(pat, "/")}, nil
}

func translate(pat string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(pat); i++ {
		switch c := pat[i]; c {
		case '*':
			if i+1 < len(pat) && pat[i+1] == '*' {
				i++
				if i+1 < len(pat) && pat[i+1] == '/' {
					// "**/" also matches nothing at all, so **/x matches x.
					i++
					b.WriteString(`(?:.*/)?`)
				} else {
					b.WriteString(`.*`)
				}
			} else {
				b.WriteString(`[^/]*`)
			}
		case '?':
			b.WriteString(`[^/]`)
		case '[':
			j := i + 1
			neg := false
			if j < len(pat) && (pat[j] == '!' || pat[j] == '^') {
				neg = true
				j++
			}
			if j < len(pat) && pat[j] == ']' {
				return "", fmt.Errorf("wildmatch: empty character class near %d", i)
			}
			end := strings.IndexByte(pat[j:], ']')
			if end < 0 {
				return "", fmt.Errorf("wildmatch: unterminated character class near %d", i)
			}
			class := pat[j : j+end]
			if strings.ContainsRune(class, '/') {
				return "", errors.New("wildmatch: '/' is not allowed in a character class")
			}
			if neg {
				b.WriteString(`[^/` + class + `]`)
			} else {
				b.WriteString(`[` + class + `]`)
			}
			i = j + end
		case '\\':
			if i+1 >= len(pat) {
				return "", errors.New("wildmatch: trailing backslash")
			}
			i++
			b.WriteString(regexp.QuoteMeta(string(pat[i])))
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	return b.String(), nil
}

// Match reports whether path matches the pattern.
func (p *Pattern) Match(path string) bool {
	if p.re.MatchString(path) {
		return true
	}
	if !p.Anchored {
		if i := strings.LastIndexByte(path, '/'); i >= 0 {
			return p.re.MatchString(path[i+1:])
		}
	}
	return false
}

// Set is an ordered list of patterns.
type Set []*Pattern

// SetFrom compiles patterns, naming the offending one on error.
func SetFrom(patterns []string) (Set, error) {
	out := make(Set, 0, len(patterns))
	for _, raw := range patterns {
		p, err := Compile(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// MatchesAny reports whether any pattern matches path.
func (s Set) MatchesAny(path string) bool {
	for _, p := range s {
		if p.Match(path) {
			return true
		}
	}
	return false
}

// Strings lists raw patterns.
func (s Set) Strings() []string {
	out := make([]string, len(s))
	for i, p := range s {
		out[i] = p.Raw
	}
	return out
}
