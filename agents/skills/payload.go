package skills

import "encoding/binary"

// textAlphabet is what text payloads are made of. JSON never escapes these
// characters, so a text payload of n bytes is exactly n bytes inside a JSON
// string (§3.4).
const textAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

// MakePayload returns n deterministic bytes of the given kind. The same
// (n, kind, seed) always returns the same bytes. Clients use it to build
// request payloads, and the blob skill uses it for its responses.
func MakePayload(n int, kind Kind, seed uint64) []byte {
	if n <= 0 {
		return []byte{}
	}
	b := make([]byte, n)
	r := splitmix64{state: seed}
	i := 0
	for ; i+8 <= n; i += 8 {
		binary.LittleEndian.PutUint64(b[i:], r.next())
	}
	if i < n {
		var tail [8]byte
		binary.LittleEndian.PutUint64(tail[:], r.next())
		copy(b[i:], tail[:])
	}
	if kind == Text {
		for i := range b {
			b[i] = textAlphabet[int(b[i])%len(textAlphabet)]
		}
	}
	return b
}

// splitmix64 is a tiny, fast, deterministic PRNG. Payloads only need to be
// reproducible and not trivially compressible, not cryptographically random.
type splitmix64 struct{ state uint64 }

func (s *splitmix64) next() uint64 {
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
