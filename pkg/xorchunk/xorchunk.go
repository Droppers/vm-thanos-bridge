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
