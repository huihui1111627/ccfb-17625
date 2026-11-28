// Package chunker splits file bytes into content-defined blocks.
//
// A gear rolling hash breaks blocks where a masked hash function of the recent
// bytes is zero. Because the cut points are decided by content, an insertion or
// deletion in the middle of a file only moves the cut points until the hash
// re-converges, so the blocks after the edit keep their identities and can be
// reused instead of retransmitted.
package chunker

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math/bits"
	"strconv"
	"strings"

	"tunnel-sync/internal/hashid"
)

// Spec describes how a stream is cut into blocks.
//
// Fixed cuts every Avg bytes. This is useful for comparison but has no shift
// resistance: inserting bytes near the front changes every later block.
// CDC cuts on a content-defined mask with average size Avg.
type Spec struct {
	Fixed bool  `json:"fixed"`
	Avg   int64 `json:"avg"`
}

// Min returns the shortest CDC block.
func (s Spec) Min() int64 {
	if s.Fixed {
		return s.Avg
	}
	m := s.Avg / 4
	if m < 1 {
		m = 1
	}
	return m
}

// Max returns the longest CDC block.
func (s Spec) Max() int64 {
	if s.Fixed {
		return s.Avg
	}
	m := s.Avg * 4
	if m < 1 {
		m = 1
	}
	return m
}

func (s Spec) mask() uint64 { return uint64(s.Avg - 1) }

// String renders the spec in the form accepted by Parse.
func (s Spec) String() string {
	if s.Fixed {
		return "fixed:" + strconv.FormatInt(s.Avg, 10)
	}
	return "cdc:" + strconv.FormatInt(s.Avg, 10)
}

// Parse accepts "auto" (handled by the caller), "fixed:4096", "cdc:8192",
// a bare power-of-two size ("4096", "8k"), or the same size prefixed by
// "fixed:"/"cdc:".
func Parse(s string) (Spec, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	if s == "" || s == "auto" {
		return Spec{}, fmt.Errorf("chunker: %q must be resolved with AutoFor", s)
	}
	fixed := false
	switch {
	case strings.HasPrefix(s, "fixed:"):
		fixed = true
		s = strings.TrimPrefix(s, "fixed:")
	case strings.HasPrefix(s, "cdc:"):
		s = strings.TrimPrefix(s, "cdc:")
	}
	n, err := parseSize(s)
	if err != nil {
		return Spec{}, err
	}
	if n < 256 {
		return Spec{}, fmt.Errorf("chunker: block size %d is too small (minimum 256)", n)
	}
	if n > 1<<30 {
		return Spec{}, fmt.Errorf("chunker: block size %d is too large", n)
	}
	if !fixed && bits.OnesCount64(uint64(n)) != 1 {
		return Spec{}, fmt.Errorf("chunker: CDC average %d must be a power of two", n)
	}
	return Spec{Fixed: fixed, Avg: n}, nil
}

func parseSize(s string) (int64, error) {
	mul := int64(1)
	for _, suf := range []struct {
		s string
		m int64
	}{{"kib", 1024}, {"kb", 1024}, {"k", 1024}, {"kib", 1024}, {"mib", 1 << 20}, {"mb", 1 << 20}, {"m", 1 << 20}} {
		if strings.HasSuffix(s, suf.s) {
			s = strings.TrimSuffix(s, suf.s)
			mul = suf.m
			break
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("chunker: bad block size %q", s)
	}
	if n <= 0 || n*mul <= 0 {
		return 0, fmt.Errorf("chunker: bad block size %q", s)
	}
	return n * mul, nil
}

// AutoFor picks a CDC average from a file's size. It is the "auto" policy:
// large maps get coarse blocks (less metadata and hashing), small config files
// get fine blocks (so a one-line edit transfers a small slice).
func AutoFor(size int64) Spec {
	switch {
	case size < 1<<20:
		return Spec{Avg: 4096}
	case size < 8<<20:
		return Spec{Avg: 8192}
	case size < 64<<20:
		return Spec{Avg: 16384}
	case size < 512<<20:
		return Spec{Avg: 32768}
	default:
		return Spec{Avg: 65536}
	}
}

// Block is one block of a file. Off and Len describe its position, ID is its
// content identity.
type Block struct {
	Off int64
	Len int64
	ID  hashid.ID
}

// Result is a whole-file chunking pass.
type Result struct {
	Size   int64
	Sum    [32]byte
	Blocks []Block
}

// Read chunks r and computes its SHA-256 in one pass.
func Read(r io.Reader, spec Spec) (Result, error) {
	h := sha256.New()
	var (
		out     Result
		cur     []byte
		start   int64
		g       uint64
		maxSize = spec.Max()
		minSize = spec.Min()
		mask    = spec.mask()
		buf     = make([]byte, 512*1024)
	)
	emit := func() {
		if len(cur) == 0 {
			return
		}
		out.Blocks = append(out.Blocks, Block{
			Off: start,
			Len: int64(len(cur)),
			ID:  hashid.Of(cur),
		})
		start += int64(len(cur))
		cur = nil
		g = 0
	}
	for {
		n, err := r.Read(buf)
		if n > 0 {
			h.Write(buf[:n])
			for i := 0; i < n; i++ {
				b := buf[i]
				cur = append(cur, b)
				size := int64(len(cur))
				if spec.Fixed {
					if size == maxSize {
						emit()
					}
					continue
				}
				g = g<<1 + gear[b]
				if (size >= minSize && g&mask == 0) || size >= maxSize {
					emit()
				}
			}
			out.Size += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return Result{}, err
		}
	}
	emit()
	copy(out.Sum[:], h.Sum(nil))
	return out, nil
}

// Chunk is the in-memory convenience form of Read.
func Chunk(p []byte, spec Spec) Result {
	return ChunkReader(bytes.NewReader(p), spec)
}

// ChunkReader is Read without the error return, for in-memory data.
func ChunkReader(r io.Reader, spec Spec) Result {
	res, err := Read(r, spec)
	if err != nil {
		panic(err) // bytes.Reader and friends never fail
	}
	return res
}

// gear is a fixed table so that all processes on all machines cut files
// identically. Values are produced by splitmix64 and therefore do not depend
// on Go's math/rand stream.
var gear [256]uint64

func init() {
	x := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		if z == 0 {
			z = 1
		}
		return z
	}
	for i := range gear {
		gear[i] = next()
	}
}
