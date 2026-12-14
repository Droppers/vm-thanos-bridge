// Package xorchunk turns raw float samples into Prometheus XOR chunks.
package xorchunk

import (
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// MaxSamplesPerChunk matches Prometheus' head chunk target size.
const MaxSamplesPerChunk = 120

// Chunk is an encoded chunk with its time range (inclusive). Enc is the zero
// value (chunkenc.EncNone) for XOR chunks; native histogram chunks set it.
type Chunk struct {
	MinTime, MaxTime int64
	Data             []byte
	Enc              chunkenc.Encoding
}

// Encoding returns the chunk's encoding (XOR unless set).
func (c Chunk) Encoding() chunkenc.Encoding {
	if c.Enc == chunkenc.EncNone {
		return chunkenc.EncXOR
	}
	return c.Enc
}

// Resolve picks the value kept when a series has two samples with the same
// timestamp. VictoriaMetrics keeps such duplicates (e.g. a staleness marker it
// wrote for a series with explicit timestamps, at the timestamp of its last
// value) and returns them in an order that changes with background merges, so
// the choice must not depend on the order: otherwise a block and a later export
// of the same window disagree. A real value beats a staleness marker (Prometheus
// would not have written that marker), then the larger value wins (like
// VictoriaMetrics' deduplication), NaNs last; ties are broken by the bits.
func Resolve(a, b float64) float64 {
	ua, ub := math.Float64bits(a), math.Float64bits(b)
	if sa, sb := ua == value.StaleNaN, ub == value.StaleNaN; sa != sb {
		if sa {
			return b
		}
		return a
	}
	if na, nb := math.IsNaN(a), math.IsNaN(b); na != nb {
		if na {
			return b
		}
		return a
	}
	switch {
	case a > b:
		return a
	case b > a:
		return b
	case ua >= ub: // equal (e.g. -0 and +0) or both NaN
		return a
	default:
		return b
	}
}

// EncodeWindows is Encode applied separately to the samples of each
// epoch-aligned window of windowMs (0 = no windows). Chunks never cross a window
// boundary and are cut exactly like a TSDB block covering that window encodes
// them, so for the same samples the bytes are identical to the block's chunks
// (Thanos then drops them as duplicates instead of deduplicating two streams).
func EncodeWindows(dst []Chunk, ts []int64, vs []float64, maxPerChunk int, windowMs int64) []Chunk {
	if windowMs <= 0 {
		return Encode(dst, ts, vs, maxPerChunk)
	}
	for len(ts) > 0 {
		end := floorTo(ts[0], windowMs) + windowMs
		n := 1
		for n < len(ts) && ts[n] < end {
			n++
		}
		dst = Encode(dst, ts[:n], vs[:n], maxPerChunk)
		ts, vs = ts[n:], vs[n:]
	}
	return dst
}

func floorTo(t, step int64) int64 {
	q := t / step
	if t%step != 0 && t < 0 {
		q--
	}
	return q * step
}

// Encode splits the (time-sorted, deduplicated) samples into XOR chunks of at
// most maxPerChunk samples and appends them to dst. The chunks of one call
// share one buffer of their total size (Data slices are capped: appending to
// one copies it), so the memory they hold is what their lengths add up to.
func Encode(dst []Chunk, ts []int64, vs []float64, maxPerChunk int) []Chunk {
	if maxPerChunk <= 0 {
		maxPerChunk = MaxSamplesPerChunk
	}
	first := len(dst)
	buf := make([]byte, 0, len(ts)+16) // XOR chunks of scraped series take ~0.1-2 bytes per sample
	for len(ts) > 0 {
		n := min(len(ts), maxPerChunk)
		// Spread samples evenly over chunks instead of leaving a tiny tail chunk,
		// e.g. 130 samples -> 65+65 instead of 120+10.
		if rest := len(ts); rest > maxPerChunk {
			chunks := (rest + maxPerChunk - 1) / maxPerChunk
			n = (rest + chunks - 1) / chunks
		}
		start := len(buf)
		buf = appendXOR(buf, ts[:n], vs[:n])
		dst = append(dst, Chunk{MinTime: ts[0], MaxTime: ts[n-1], Data: buf[start:]}) // right length; re-sliced below
		ts, vs = ts[n:], vs[n:]
	}
	// Trim the spare capacity (the external sort budgets chunks by length), and
	// point every chunk into the final buffer.
	if cap(buf) > len(buf)+len(buf)/8+64 {
		buf = append(make([]byte, 0, len(buf)), buf...)
	}
	off := 0
	for i := first; i < len(dst); i++ {
		end := off + len(dst[i].Data)
		dst[i].Data = buf[off:end:end]
		off = end
	}
	return dst
}

// appendXOR appends a Prometheus XOR chunk of the samples (at most 65535) to
// dst: byte for byte what chunkenc's XOR appender writes, without its
// bit-at-a-time stream.
func appendXOR(dst []byte, ts []int64, vs []float64) []byte {
	start := len(dst)
	dst = append(dst, 0, 0) // number of samples, set below
	w := bitWriter{b: dst}
	w.bytes(binary.AppendVarint(w.scratch[:0], ts[0]))
	w.write(math.Float64bits(vs[0]), 64)
	leading, trailing := uint8(0xff), uint8(0)
	var tDelta uint64
	for i := 1; i < len(ts); i++ {
		d := uint64(ts[i] - ts[i-1])
		if i == 1 {
			w.bytes(binary.AppendUvarint(w.scratch[:0], d))
		} else {
			// Delta of deltas, in buckets like Prometheus (Gorilla with wider
			// buckets for millisecond timestamps).
			switch dod := int64(d - tDelta); {
			case dod == 0:
				w.write(0, 1)
			case -(1<<13-1) <= dod && dod <= 1<<13:
				w.write(0b10<<14|uint64(dod)&(1<<14-1), 16)
			case -(1<<16-1) <= dod && dod <= 1<<16:
				w.write(0b110<<17|uint64(dod)&(1<<17-1), 20)
			case -(1<<19-1) <= dod && dod <= 1<<19:
				w.write(0b1110<<20|uint64(dod)&(1<<20-1), 24)
			default:
				w.write(0b1111, 4)
				w.write(uint64(dod), 64)
			}
		}
		tDelta = d
		// Value: XOR with the previous value, reusing the previous window of
		// meaningful bits when the new one fits in it.
		delta := math.Float64bits(vs[i]) ^ math.Float64bits(vs[i-1])
		if delta == 0 {
			w.write(0, 1)
			continue
		}
		newLeading, newTrailing := uint8(bits.LeadingZeros64(delta)), uint8(bits.TrailingZeros64(delta))
		if newLeading >= 32 {
			newLeading = 31 // 5 bits
		}
		if leading != 0xff && newLeading >= leading && newTrailing >= trailing {
			w.write(0b10, 2)
			w.write(delta>>trailing, uint(64-leading-trailing))
			continue
		}
		leading, trailing = newLeading, newTrailing
		sigbits := 64 - newLeading - newTrailing // 64 is written as 0 (6 bits)
		w.write(0b11<<11|uint64(newLeading)<<6|uint64(sigbits)&(1<<6-1), 13)
		w.write(delta>>newTrailing, uint(sigbits))
	}
	dst = w.flush()
	binary.BigEndian.PutUint16(dst[start:], uint16(len(ts)))
	return dst
}

// bitWriter appends bits most significant first, 64 at a time.
type bitWriter struct {
	b       []byte
	acc     uint64 // pending bits, left-aligned
	n       uint   // number of pending bits, < 64
	scratch [binary.MaxVarintLen64]byte
}

// write appends the nbits (1..64) right-most bits of u.
func (w *bitWriter) write(u uint64, nbits uint) {
	if nbits < 64 {
		u &= 1<<nbits - 1
	}
	free := 64 - w.n
	if nbits < free {
		w.acc |= u << (free - nbits)
		w.n += nbits
		return
	}
	over := nbits - free // bits that don't fit any more
	w.b = binary.BigEndian.AppendUint64(w.b, w.acc|u>>over)
	w.n, w.acc = over, 0
	if over > 0 {
		w.acc = u << (64 - over)
	}
}

func (w *bitWriter) bytes(p []byte) {
	if w.n == 0 { // byte-aligned (always the case for the varints of the first two samples)
		w.b = append(w.b, p...)
		return
	}
	for _, c := range p {
		w.write(uint64(c), 8)
	}
}

// flush appends the pending bits, padding the last byte with zeros.
func (w *bitWriter) flush() []byte {
	for ; w.n > 0; w.n -= min(w.n, 8) {
		w.b = append(w.b, byte(w.acc>>56))
		w.acc <<= 8
	}
	return w.b
}

// Decode appends all samples of an XOR chunk to ts/vs.
func Decode(data []byte, ts []int64, vs []float64) ([]int64, []float64, error) {
	c, err := chunkenc.FromData(chunkenc.EncXOR, data)
	if err != nil {
		return ts, vs, err
	}
	it := c.Iterator(nil)
	for it.Next() == chunkenc.ValFloat {
		t, v := it.At()
		ts = append(ts, t)
		vs = append(vs, v)
	}
	return ts, vs, it.Err()
}
