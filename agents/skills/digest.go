package skills

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
)

// Digest hashes a sequence of updates. The equivalence tests (§5) compute it
// over what a client received through ABP and through HTTP, and over a direct
// Run, and check that all three match.
//
// It covers each update's Seq, Progress, Final and Data, but not Kind: Kind
// only says how the data was represented on the wire.
type Digest struct {
	h hash.Hash
	n int
}

// NewDigest returns an empty digest.
func NewDigest() *Digest { return &Digest{h: sha256.New()} }

// Add appends one update to the digest.
func (d *Digest) Add(u Update) {
	var hdr [14]byte
	binary.BigEndian.PutUint32(hdr[0:], u.Seq)
	hdr[4] = u.Progress
	if u.Final {
		hdr[5] = 1
	}
	binary.BigEndian.PutUint64(hdr[6:], uint64(len(u.Data)))
	d.h.Write(hdr[:])
	d.h.Write(u.Data)
	d.n++
}

// Count is the number of updates added.
func (d *Digest) Count() int { return d.n }

// Sum returns the digest as a hex string.
func (d *Digest) Sum() string { return hex.EncodeToString(d.h.Sum(nil)) }

// Expected runs s directly, with no transport, and returns the digest of its
// updates.
func Expected(ctx context.Context, s Skill, p Params) (string, error) {
	d := NewDigest()
	err := s.Run(ctx, p, func(u Update) error { d.Add(u); return nil })
	return d.Sum(), err
}
