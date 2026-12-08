package xorchunk

import (
	"bytes"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/value"
)

func TestEncodeWindowsCutsAtWindowBoundaries(t *testing.T) {
	const w = 7200_000
	var ts []int64
	var vs []float64
	for x := int64(w - 600_000); x < 3*w+600_000; x += 30_000 { // spans 4 windows
		ts = append(ts, x)
		vs = append(vs, float64(x))
	}
	got := EncodeWindows(nil, ts, vs, MaxSamplesPerChunk, w)
	// Expected: Encode applied to each window's samples separately.
	var want []Chunk
	for start := 0; start < len(ts); {
		end := start
		for end < len(ts) && ts[end]/w == ts[start]/w {
			end++
		}
		want = Encode(want, ts[start:end], vs[start:end], MaxSamplesPerChunk)
		start = end
	}
	if len(got) != len(want) {
		t.Fatalf("got %d chunks, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].MinTime/w != got[i].MaxTime/w {
			t.Fatalf("chunk %d crosses a window boundary: %d-%d", i, got[i].MinTime, got[i].MaxTime)
		}
		if !bytes.Equal(got[i].Data, want[i].Data) || got[i].MinTime != want[i].MinTime {
			t.Fatalf("chunk %d differs", i)
		}
	}
	if n := len(EncodeWindows(nil, ts, vs, MaxSamplesPerChunk, 0)); n != len(Encode(nil, ts, vs, MaxSamplesPerChunk)) {
		t.Fatal("window 0 must behave like Encode")
	}
}

func TestResolveIsOrderIndependent(t *testing.T) {
	stale := math.Float64frombits(value.StaleNaN)
	negZero := math.Copysign(0, -1)
	pairs := [][3]float64{ // a, b, want
		{3.038014, stale, 3.038014},
		{1, 2, 2},
		{math.NaN(), 1, 1},
		{math.NaN(), stale, math.NaN()},
		{negZero, 0, negZero}, // equal: the larger bit pattern, in either order
		{math.Inf(-1), -5, -5},
	}
	for _, p := range pairs {
		x, y := Resolve(p[0], p[1]), Resolve(p[1], p[0])
		if math.Float64bits(x) != math.Float64bits(y) {
			t.Errorf("Resolve(%v, %v) depends on the order: %v vs %v", p[0], p[1], x, y)
		}
		if math.Float64bits(x) != math.Float64bits(p[2]) {
			t.Errorf("Resolve(%v, %v) = %v, want %v", p[0], p[1], x, p[2])
		}
	}
}
