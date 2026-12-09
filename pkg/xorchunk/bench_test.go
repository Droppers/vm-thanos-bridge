package xorchunk

import (
	"math"
	"math/rand"
	"testing"
)

// benchSeries returns n samples of a typical scraped series of the given kind:
// a 30s interval with a few milliseconds of jitter, and values like those of
// constant series (up, *_info), counters and gauges.
func benchSeries(rng *rand.Rand, kind, n int) ([]int64, []float64) {
	ts := make([]int64, n)
	vs := make([]float64, n)
	t := int64(1_700_000_000_000)
	v := float64(rng.Intn(1000))
	for i := range n {
		ts[i] = t + rng.Int63n(7) - 3
		t += 30_000
		switch kind % 4 {
		case 0: // constant
			vs[i] = 1
		case 1: // counter
			v += float64(rng.Intn(50))
			vs[i] = v
		case 2: // gauge of bytes
			vs[i] = float64(200<<20 + rng.Intn(1<<20)*4096)
		case 3: // ratio with decimals
			vs[i] = math.Round(rng.Float64()*1e6) / 1e6
		}
	}
	return ts, vs
}

func BenchmarkEncode(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	type series struct {
		ts []int64
		vs []float64
	}
	var ss []series
	for k := range 64 {
		ts, vs := benchSeries(rng, k, 240) // a 2h window
		ss = append(ss, series{ts, vs})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := ss[i%len(ss)]
		_ = Encode(nil, s.ts, s.vs, MaxSamplesPerChunk)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*240), "ns/sample")
}
