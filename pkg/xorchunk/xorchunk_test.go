package xorchunk

import (
	"bytes"
	"testing"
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
