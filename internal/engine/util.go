package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"tunnel-sync/internal/hashid"
	"tunnel-sync/internal/plan"
	"tunnel-sync/internal/wildmatch"
)

// hexSum renders a SHA-256 as lowercase hex.
func hexSum(sum [32]byte) string { return hex.EncodeToString(sum[:]) }

// parseSum accepts a 64-character hex SHA-256 and returns the zero sum when it
// cannot parse one. Wire paths that end up here already came from a trusted
// hub, and the receiver always re-verifies with the real file hash.
func parseSum(s string) [32]byte {
	sum, err := hashid.ParseHex(s)
	if err != nil {
		return [32]byte{}
	}
	return sum
}

// cleanRel normalises a slash-relative path and rejects anything that could
// escape a root (absolute paths, ".." elements, NUL bytes).
func cleanRel(p string) (string, error) {
	if p == "" || strings.ContainsRune(p, '\x00') {
		return "", ErrBadPath
	}
	if strings.HasPrefix(p, "/") || strings.HasPrefix(p, `\`) {
		return "", ErrBadPath
	}
	p = strings.ReplaceAll(p, `\`, "/")
	if p != path.Clean(p) {
		return "", ErrBadPath
	}
	if p == "." || p == ".." || strings.HasPrefix(p, "../") {
		return "", ErrBadPath
	}
	for _, el := range strings.Split(p, "/") {
		if el == "" || el == "." || el == ".." {
			return "", ErrBadPath
		}
	}
	return p, nil
}

// joinRel resolves a clean relative path under base.
func joinRel(base, rel string) string {
	return filepath.Join(base, filepath.FromSlash(rel))
}

// relSlash turns an absolute path inside base into a slash relative path.
func relSlash(base, abs string) (string, error) {
	r, err := filepath.Rel(base, abs)
	if err != nil {
		return "", err
	}
	r = filepath.ToSlash(r)
	if _, err := cleanRel(r); err != nil {
		return "", err
	}
	return r, nil
}

// underBase reports whether abs is strictly inside base (base itself is not
// "under" base).
func underBase(abs, base string) bool {
	r, err := filepath.Rel(filepath.Clean(base), filepath.Clean(abs))
	if err != nil {
		return false
	}
	return r != "." && r != ".." && !strings.HasPrefix(r, ".."+string(filepath.Separator))
}

// excludedDir reports whether a directory name is the engine's own scratch
// space and must never be synced or walked.
func excludedDir(name string) bool {
	switch name {
	case ".syncwork", "hubchunks", "robotchunks", "stage", "hub.idx", "client.idx", "pending.gob":
		return true
	}
	return strings.HasPrefix(name, ".synctmp")
}

// excludedFile reports whether a file name is tool scratch (staging files,
// index files) and must never be synced.
func excludedFile(name string) bool {
	return strings.HasSuffix(name, ".synctmp") ||
		name == "hub.idx" || name == "client.idx" ||
		name == "pending.gob" || name == "index.gob" ||
		strings.HasPrefix(name, ".syncwork")
}

// hashBytes is the authoritative whole-file checksum.
func hashBytes(p []byte) [32]byte { return sha256.Sum256(p) }

// hashReader hashes r in one streaming pass and returns the sum and byte count.
func hashReader(r io.Reader) ([32]byte, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return [32]byte{}, n, err
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, n, nil
}

// hashPath hashes a file on disk in a single streaming pass.
func hashPath(p string) ([32]byte, int64, error) {
	f, err := os.Open(p)
	if err != nil {
		return [32]byte{}, 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return [32]byte{}, n, err
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, n, nil
}

// writeFileAtomic writes data to path through a temporary file and a rename.
func writeFileAtomic(p string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, p)
}

// compileGlobs builds a wildmatch set, treating a compile error as fatal: a
// mistyped pattern should be reported, not silently ignored.
func compileGlobs(patterns []string) (wildmatch.Set, error) {
	cleaned := make([]string, 0, len(patterns))
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		cleaned = append(cleaned, p)
	}
	if len(cleaned) == 0 {
		return nil, nil
	}
	return wildmatch.SetFrom(cleaned)
}

// mergeSpans sorts and unions a list of half-open ranges.
func mergeSpans(in []spanPair) []spanPair {
	if len(in) == 0 {
		return nil
	}
	// Insertion sort: lists are short (one per reuse piece or data batch).
	out := append([]spanPair(nil), in...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].start < out[j-1].start; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	merged := out[:1]
	for _, s := range out[1:] {
		last := &merged[len(merged)-1]
		if s.start <= last.start+last.length {
			if end := s.start + s.length; end > last.start+last.length {
				last.length = end - last.start
			}
			continue
		}
		merged = append(merged, s)
	}
	return merged
}

// spanPair is an internal half-open range.
type spanPair struct {
	start  int64
	length int64
}

// subtractSpans returns the parts of [start,start+length) not covered by cut.
func subtractSpans(start, length int64, cut []plan.Span) []plan.Span {
	if length <= 0 {
		return nil
	}
	pieces := mergeSpans(toSpanPairs(cut))
	cursor := start
	end := start + length
	var out []plan.Span
	for _, c := range pieces {
		if c.start+c.length <= cursor {
			continue
		}
		if c.start >= end {
			break
		}
		if c.start > cursor {
			out = append(out, plan.Span{Start: cursor, Len: c.start - cursor})
		}
		if e := c.start + c.length; e > cursor {
			cursor = e
		}
	}
	if cursor < end {
		out = append(out, plan.Span{Start: cursor, Len: end - cursor})
	}
	return out
}

func toSpanPairs(in []plan.Span) []spanPair {
	out := make([]spanPair, 0, len(in))
	for _, s := range in {
		if s.Len > 0 {
			out = append(out, spanPair{start: s.Start, length: s.Len})
		}
	}
	return out
}
