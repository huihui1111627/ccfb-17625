// Package rng is a deterministic, seedable random source used by the
// self-test data generator and the network fault injector.
//
// It is its own implementation (xoshiro256** seeded by splitmix64) rather than
// math/rand, so generated corpora stay identical across Go versions: a fixed
// seed always reproduces the same multi-hundred-megabyte test set.
package rng

// Rand is a deterministic xoshiro256** generator.
type Rand struct {
	s [4]uint64
}

// New builds a generator from a 64-bit seed.
func New(seed uint64) *Rand {
	r := &Rand{}
	x := seed
	for i := 0; i < 4; i++ {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		r.s[i] = z
	}
	if r.s[0] == 0 && r.s[1] == 0 && r.s[2] == 0 && r.s[3] == 0 {
		r.s[0] = 0x9e3779b97f4a7c15
	}
	for i := 0; i < 16; i++ {
		r.next()
	}
	return r
}

func rotl(x uint64, k uint) uint64 { return x<<k | x>>(64-k) }

func (r *Rand) next() uint64 {
	result := rotl(r.s[1]*5, 7) * 9
	t := r.s[1] << 17
	r.s[2] ^= r.s[0]
	r.s[3] ^= r.s[1]
	r.s[1] ^= r.s[2]
	r.s[0] ^= r.s[3]
	r.s[2] ^= t
	r.s[3] = rotl(r.s[3], 45)
	return result
}

// Uint64 returns the next 64-bit value.
func (r *Rand) Uint64() uint64 { return r.next() }

// Intn returns a value in [0,n) for n>0 and 0 for n<=0.
func (r *Rand) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Uint64() % uint64(n))
}

// Int63n returns a value in [0,n).
func (r *Rand) Int63n(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return int64(r.Uint64() % uint64(n))
}

// Int64Range returns a value in [lo,hi).
func (r *Rand) Int64Range(lo, hi int64) int64 {
	if hi <= lo {
		return lo
	}
	return lo + r.Int63n(hi-lo)
}

// Float64 returns a value in [0,1).
func (r *Rand) Float64() float64 {
	return float64(r.Uint64()>>11) / (1 << 53)
}

// Bool returns a random bool.
func (r *Rand) Bool() bool { return r.Uint64()&1 == 1 }

// Bytes fills p with deterministic random bytes. Point clouds and model
// weights are incompressible, so this is what the real files look like:
// chunking and hashing behave realistically.
func (r *Rand) Bytes(p []byte) {
	i := 0
	for ; i+8 <= len(p); i += 8 {
		v := r.next()
		p[i] = byte(v)
		p[i+1] = byte(v >> 8)
		p[i+2] = byte(v >> 16)
		p[i+3] = byte(v >> 24)
		p[i+4] = byte(v >> 32)
		p[i+5] = byte(v >> 40)
		p[i+6] = byte(v >> 48)
		p[i+7] = byte(v >> 56)
	}
	if i < len(p) {
		v := r.next()
		for k := uint(0); i < len(p); i, k = i+1, k+1 {
			p[i] = byte(v >> (8 * (k % 8)))
		}
	}
}

// BytesN returns n deterministic random bytes.
func (r *Rand) BytesN(n int) []byte {
	p := make([]byte, n)
	r.Bytes(p)
	return p
}

// Perm returns a permutation of [0,n) using the generator.
func (r *Rand) Perm(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	for i := n - 1; i > 0; i-- {
		j := r.Intn(i + 1)
		out[i], out[j] = out[j], out[i]
	}
	return out
}
