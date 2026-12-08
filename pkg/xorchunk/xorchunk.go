// Package xorchunk turns raw float samples into Prometheus XOR chunks.
package xorchunk

import (
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// MaxSamplesPerChunk matches Prometheus' head chunk target size.
const MaxSamplesPerChunk = 120

// Chunk is an encoded XOR chunk with its time range (inclusive).
type Chunk struct {
	MinTime, MaxTime int64
	Data             []byte
}

// Encode splits the (time-sorted, deduplicated) samples into XOR chunks of at
// most maxPerChunk samples and appends them to dst.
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

func Encode(dst []Chunk, ts []int64, vs []float64, maxPerChunk int) []Chunk {
	if maxPerChunk <= 0 {
		maxPerChunk = MaxSamplesPerChunk
	}
	for len(ts) > 0 {
		n := min(len(ts), maxPerChunk)
		// Spread samples evenly over chunks instead of leaving a tiny tail chunk,
		// e.g. 130 samples -> 65+65 instead of 120+10.
		if rest := len(ts); rest > maxPerChunk {
			chunks := (rest + maxPerChunk - 1) / maxPerChunk
			n = (rest + chunks - 1) / chunks
		}
		c := chunkenc.NewXORChunk()
		app, err := c.Appender()
		if err != nil {
			panic(err) // cannot happen for a fresh XOR chunk
		}
		for i := 0; i < n; i++ {
			app.Append(ts[i], vs[i])
		}
		dst = append(dst, Chunk{MinTime: ts[0], MaxTime: ts[n-1], Data: c.Bytes()})
		ts, vs = ts[n:], vs[n:]
	}
	return dst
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
