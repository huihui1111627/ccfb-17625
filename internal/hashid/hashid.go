// Package hashid provides the content identities and advertised fingerprints
// used by the whole-file sync tool.
//
// Block IDs are 64-bit folds of SHA-256 over the block bytes. They are content
// identities (a block means the same bytes wherever it appears), so two robots
// and the hub can exchange them freely. Missing blocks are caught by the
// file-level SHA-256 verification, which is the authority; block IDs are a
// routing hint.
package hashid

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
)

// Size is the on-the-wire size of a block ID.
const Size = 8

// ID is a 64-bit block identity.
type ID uint64

// Of returns the ID for a non-empty block.
func Of(p []byte) ID {
	b := sha256.Sum256(p)
	return ID(binary.LittleEndian.Uint64(b[:8]))
}

// SumFile hashes a file's bytes with SHA-256 (the authoritative checksum).
func SumFile(p []byte) [32]byte { return sha256.Sum256(p) }

// Hex renders a file checksum as lowercase hex.
func Hex(sum [32]byte) string { return hex.EncodeToString(sum[:]) }

// ParseHex parses a 64-character hex SHA-256 value.
func ParseHex(s string) ([32]byte, error) {
	var out [32]byte
	if len(s) != 64 {
		return out, errors.New("hashid: checksum must be 64 hex characters")
	}
	for i := 0; i < 32; i++ {
		hi := unhex(s[2*i])
		lo := unhex(s[2*i+1])
		if hi < 0 || lo < 0 {
			return out, fmt.Errorf("hashid: bad hex at %d", 2*i)
		}
		out[i] = byte(hi<<4 | lo)
	}
	return out, nil
}

func unhex(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// Fingerprint traffic
//
// Cross-spec matching does not ship per-block fingerprints. The robot already
// holds the previous bytes, so the hub sends the new file's block IDs and the
// robot looks them up in its local chunk index. That is exact (block IDs are
// content identities) and costs no extra index transfer, at the price of the
// robot chunking candidate files itself. See package plan and engine.
