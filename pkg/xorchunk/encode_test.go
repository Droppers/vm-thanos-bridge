package xorchunk

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"

	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// prometheusXOR is the reference: Prometheus' own XOR appender.
func prometheusXOR(ts []int64, vs []float64) []byte {
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	if err != nil {
		panic(err)
	}
	for i := range ts {
		app.Append(0, ts[i], vs[i]) // no start timestamp: plain XOR encoding
	}
	return c.Bytes()
}

func randomSamples(rng *rand.Rand, n int) ([]int64, []float64) {
	ts := make([]int64, n)
	vs := make([]float64, n)
	t := rng.Int63n(1<<41) - 1<<40
	step := []int64{1, 15_000, 30_000, 60_000}[rng.Intn(4)]
	v := rng.NormFloat64() * 1e3
	kind := rng.Intn(6)
	for i := range n {
		ts[i] = t
		switch r := rng.Intn(100); {
		case r < 70:
			t += step
		case r < 85:
			t += step + rng.Int63n(20) - 10 // jitter
		case r < 92:
			t += rng.Int63n(1 << 20) // every dod bucket
		case r < 96:
			t += rng.Int63n(1 << 40) // beyond 20 bits
		case r < 98:
			t -= rng.Int63n(1 << 30) // backwards (not valid input, still encodable)
		}
		switch kind {
		case 0: // constant
			v = 1
		case 1: // counter
			v += float64(rng.Intn(100))
		case 2: // decimals
			v = math.Round(rng.Float64()*1e6) / 1e6
		case 3: // anything
			v = math.Float64frombits(rng.Uint64())
		case 4: // small changes of a large value
			v = 1e12 + float64(rng.Intn(3))
		case 5: // special values
			v = []float64{0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(), math.Float64frombits(value.StaleNaN), 1.5, -2}[rng.Intn(8)]
		}
		vs[i] = v
	}
	return ts, vs
}

func TestAppendXORMatchesPrometheus(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for i := range 20_000 {
		ts, vs := randomSamples(rng, 1+rng.Intn(300))
		want := prometheusXOR(ts, vs)
		got := appendXOR([]byte{0xAA}, ts, vs) // after existing bytes
		if got[0] != 0xAA || !bytes.Equal(got[1:], want) {
			t.Fatalf("case %d (%d samples): bytes differ\n got  %x\n want %x", i, len(ts), got[1:], want)
		}
	}
}

func TestEncodeMatchesPrometheus(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	for range 2000 {
		ts, vs := randomSamples(rng, 1+rng.Intn(1000))
		chunks := Encode(nil, ts, vs, MaxSamplesPerChunk)
		off := 0
		for _, c := range chunks {
			n := int(binary.BigEndian.Uint16(c.Data))
			if want := prometheusXOR(ts[off:off+n], vs[off:off+n]); !bytes.Equal(c.Data, want) || c.MinTime != ts[off] || c.MaxTime != ts[off+n-1] {
				t.Fatalf("chunk at %d differs", off)
			}
			if cap(c.Data) != len(c.Data) {
				t.Fatal("chunk data not capped")
			}
			off += n
		}
		if off != len(ts) {
			t.Fatalf("%d of %d samples encoded", off, len(ts))
		}
	}
}

func FuzzAppendXOR(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16})
	f.Fuzz(func(t *testing.T, data []byte) {
		var ts []int64
		var vs []float64
		for ; len(data) >= 16; data = data[16:] {
			ts = append(ts, int64(binary.LittleEndian.Uint64(data)))
			vs = append(vs, math.Float64frombits(binary.LittleEndian.Uint64(data[8:])))
		}
		if len(ts) == 0 {
			return
		}
		if got, want := appendXOR(nil, ts, vs), prometheusXOR(ts, vs); !bytes.Equal(got, want) {
			t.Fatalf("bytes differ for %v %v", ts, vs)
		}
	})
}
