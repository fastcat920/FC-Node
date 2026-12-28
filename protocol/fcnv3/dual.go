package fcnv3

import (
	"math/bits"
	"time"
)

// Context 2 uses the context-1 header with K=11 or 12. Index K is P (XOR);
// index K+1 is Q, a second independent erasure equation. Apply the
// same equations to each byte of the big-endian length, then the payload
// zero-extended to the widest shard. Only two running sums are retained.
const (
	dualContext = 2
	dualK       = 12
)

type weightedParity struct {
	size uint16
	sum  [MaxUDPPayload]byte
}

// P+Q over GF(256), polynomial 0x11d. The coefficient of shard i is i+1.
// Coefficients and pairwise differences are all in 1..15. Division is
// the inverse permutation for each nonzero coefficient.
type parityTables struct {
	mul, div [16][256]byte
}

var pq = func() parityTables {
	var p parityTables
	for a := 1; a < 16; a++ {
		for i := 0; i < 256; i++ {
			b, x := byte(i), byte(0)
			for c := a; c > 0; c >>= 1 {
				if c&1 != 0 {
					x ^= b
				}
				if b&128 == 0 {
					b <<= 1
				} else {
					b = (b << 1) ^ 0x1d
				}
			}
			p.mul[a][i], p.div[a][x] = x, byte(i)
		}
	}
	return p
}()

func scaleSize(row *[256]byte, n uint16) uint16 {
	return uint16(row[n>>8])<<8 | uint16(row[byte(n)])
}

func (q *weightedParity) add(index int, p []byte, n uint16) {
	row := &pq.mul[index+1]
	q.size ^= scaleSize(row, n)
	for i, v := range p {
		q.sum[i] ^= row[v]
	}
}

func (b *fecBlock) reset(id uint32, k int, dual bool) {
	q := b.q
	*b = fecBlock{id: id, k: k}
	if dual {
		if q == nil {
			q = new(weightedParity)
		} else {
			*q = weightedParity{}
		}
		b.q = q
	}
}

func validShard(p []byte, n int) bool {
	if n < fecMinSize || n > len(p) {
		return false
	}
	for _, b := range p[n:] {
		if b != 0 {
			return false
		}
	}
	return true
}

// Reconstruct only when the number of independent equations is sufficient.
// In particular, loss of P does not prevent Q from recovering one original.
// A corrupt length or nonzero padding invalidates the entire reconstruction.
func (b *fecBlock) recover(missing uint16) (first, second []byte) {
	if missing == 0 || bits.OnesCount16(missing) > 2 {
		return nil, nil
	}
	a := bits.TrailingZeros16(missing) + 1
	if missing&(missing-1) == 0 {
		if b.mask&(1<<b.k) != 0 {
			n := int(b.xorLen)
			if !validShard(b.sum[:b.width], n) {
				return nil, nil
			}
			return append([]byte(nil), b.sum[:n]...), nil
		}
		if b.q == nil || b.mask&(1<<(b.k+1)) == 0 {
			return nil, nil
		}
		div := &pq.div[a]
		n := int(scaleSize(div, b.q.size))
		if !validShard(b.q.sum[:b.width], n) {
			return nil, nil
		}
		original := make([]byte, n)
		for i, v := range b.q.sum[:n] {
			original[i] = div[v]
		}
		return original, nil
	}
	if b.q == nil || b.mask>>b.k != 3 {
		return nil, nil
	}
	c := bits.Len16(missing)
	// P=X+Y, Q=aX+cY, so Y=(Q+aP)/(a+c), X=P+Y.
	ma, div := &pq.mul[a], &pq.div[a^c]
	n2 := int(scaleSize(div, b.q.size^scaleSize(ma, b.xorLen)))
	n1 := int(b.xorLen) ^ n2
	if min(n1, n2) < fecMinSize || max(n1, n2) > b.width {
		return nil, nil
	}
	first, second = make([]byte, n1), make([]byte, n2)
	for i, v := range b.sum[:b.width] {
		y := div[b.q.sum[i]^ma[v]]
		x := v ^ y
		if i < n1 {
			first[i] = x
		} else if x != 0 {
			return nil, nil
		}
		if i < n2 {
			second[i] = y
		} else if y != 0 {
			return nil, nil
		}
	}
	return first, second
}

func fitsDual(n, size int) bool {
	return 5*(2*(size+fecRepairHeader)+n*(fecHeader-1)) <= n*(size+1)
}

// Fit a whole group within the existing lifetime. Never wait for a full
// group before submitting an original, and never start a group that the
// measured cadence cannot complete. Mixed-size costs are rechecked at send.
func (f *datagramFEC) layout(now time.Time, size int) (k, stride int, dual bool) {
	stride = 1
	if f.loss.burst > 0 {
		stride = len(f.tx)
	}
	w := f.quality
	if w != nil && !w.lastData.IsZero() {
		gap := now.Sub(w.lastData)
		if gap > fecMaxSpan {
			w.gap = fecMaxSpan
		} else if w.gap == 0 {
			w.gap = gap
		} else {
			w.gap = (7*w.gap + gap) / 8
		}
	}
	if w != nil {
		w.lastData = now
	}
	if e := f.early; e != nil {
		if e.warm && f.dual && fitsDual(dualK, size) && (f.timed != nil || f.loss.group == 0 || w.interleave > 0) {
			return dualK, len(f.tx), true
		}
		if e.quick && f.loss.group > 0 && w.gap <= 12*time.Millisecond {
			return groupSize(6, size), 1, false
		}
	}
	if f.loss.group == 0 {
		return 0, 1, false
	}
	k = groupSize(f.loss.group, size)
	if w == nil {
		return k, stride, false
	}
	count := dualK
	if w.shortGroup && fitsDual(dualK-1, size) {
		count--
	}
	if f.dual && w.severe && fitsDual(count, size) && w.gap*time.Duration(count-1) <= fecMaxSpan {
		k, dual = count, true
		if stride > 1 && w.wide == 0 {
			stride = 2
		}
	}
	for stride > 1 && w.gap*time.Duration(stride*(k-1)) > fecMaxSpan {
		stride--
	}
	if w.gap*time.Duration(k-1) > fecMaxSpan {
		k = groupSize(6, size)
		if w.gap*time.Duration(k-1) > fecMaxSpan {
			return 0, 1, false
		}
	}
	return k, stride, dual
}
