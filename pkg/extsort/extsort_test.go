package extsort

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"

	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

type cancelAtCheckpoint struct {
	context.Context
	check func()
}

func (c cancelAtCheckpoint) Err() error {
	c.check()
	return c.Context.Err()
}

func TestCancelIntermediateMerge(t *testing.T) {
	old := MaxFanIn
	MaxFanIn = 2
	defer func() { MaxFanIn = old }()
	dir := filepath.Join(t.TempDir(), "runs")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Cancel only after opening the intermediate output. This exercises the
	// merge's own cancellation check, not the one at the start of Iterate.
	output := tmpRunPath(dir, 0)
	s := NewWithContext(cancelAtCheckpoint{ctx, func() {
		if _, err := os.Stat(output); err == nil {
			cancel()
		}
	}}, dir, 1, false)
	for i := range 3 {
		if err := s.Add(Record{Labels: labels.FromStrings("__name__", fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	err := s.Iterate(func(Record) error {
		t.Fatal("must not emit records once the intermediate merge was canceled")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation from the disk merge, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary runs not removed: %v", err)
	}
}

func TestSortMergeSpill(t *testing.T) {
	for _, limit := range []int{1, 4 << 10, 64 << 20} { // spill every record, some runs, in memory
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			rng := rand.New(rand.NewSource(1))
			const n = 2000
			type frag struct {
				l  labels.Labels
				ts []int64
				vs []float64
			}
			var frags []frag
			want := map[string]int{} // samples per series
			for i := 0; i < n; i++ {
				l := labels.FromStrings("__name__", fmt.Sprintf("m%d", i%13), "i", fmt.Sprint(i))
				var ts []int64
				var vs []float64
				for k := 0; k < 50; k++ {
					ts = append(ts, int64(k*1000))
					vs = append(vs, float64(k))
				}
				want[l.String()] = len(ts)
				if i%7 == 0 { // overlapping fragments
					frags = append(frags, frag{l, ts[:30], vs[:30]}, frag{l, ts[25:], vs[25:]})
				} else {
					frags = append(frags, frag{l, ts, vs})
				}
			}
			rng.Shuffle(len(frags), func(i, j int) { frags[i], frags[j] = frags[j], frags[i] })

			s := New(filepath.Join(t.TempDir(), "x"), limit, true)
			defer s.Close()
			for _, f := range frags {
				if err := s.Add(Record{Labels: f.l, Chunks: xorchunk.Encode(nil, f.ts, f.vs, 120)}); err != nil {
					t.Fatal(err)
				}
			}
			var lastSym string
			nsym := 0
			if err := s.Symbols(func(sym string) error {
				if nsym > 0 && sym <= lastSym {
					t.Fatalf("symbols not sorted/unique: %q after %q", sym, lastSym)
				}
				lastSym = sym
				nsym++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			var prev labels.Labels
			got := 0
			if err := s.Iterate(func(r Record) error {
				if got > 0 && labels.Compare(prev, r.Labels) >= 0 {
					t.Fatalf("not sorted: %s after %s", r.Labels, prev)
				}
				prev = r.Labels
				var ts []int64
				var vs []float64
				for _, c := range r.Chunks {
					ts, vs, _ = xorchunk.Decode(c.Data, ts, vs)
				}
				if len(ts) != want[r.Labels.String()] {
					t.Fatalf("%s: %d samples, want %d", r.Labels, len(ts), want[r.Labels.String()])
				}
				got++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if got != n {
				t.Fatalf("got %d series want %d", got, n)
			}
			if s.Fragments != n/7+1 {
				t.Fatalf("fragments %d", s.Fragments)
			}
			if limit == 1 && s.Runs() < 100 {
				t.Fatalf("expected many runs, got %d", s.Runs())
			}
			if limit == 64<<20 && s.Runs() != 0 {
				t.Fatalf("expected in-memory sort, got %d runs", s.Runs())
			}
		})
	}
}

// Duplicate timestamps across fragments resolve the same way with or without spilling.
func TestDuplicateTimestampsAreDeterministic(t *testing.T) {
	lset := labels.FromStrings("__name__", "m")
	for _, budget := range []int{1, 1 << 20} {
		s := New(t.TempDir(), budget, false)
		for _, v := range []float64{3, 1, 2} {
			if err := s.Add(Record{Labels: lset, Chunks: xorchunk.Encode(nil, []int64{1000}, []float64{v}, xorchunk.MaxSamplesPerChunk)}); err != nil {
				t.Fatal(err)
			}
		}
		var got []float64
		if err := s.Iterate(func(r Record) error {
			for _, c := range r.Chunks {
				_, vs, err := xorchunk.Decode(c.Data, nil, nil)
				if err != nil {
					return err
				}
				got = append(got, vs...)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0] != 3 {
			t.Fatalf("budget %d: got %v, want [3]", budget, got)
		}
		s.Close()
	}
}

func TestMergeResolvesDuplicatesIndependentOfOrder(t *testing.T) {
	stale := math.Float64frombits(value.StaleNaN)
	a := xorchunk.Encode(nil, []int64{1000, 2000}, []float64{1, stale}, xorchunk.MaxSamplesPerChunk)
	b := xorchunk.Encode(nil, []int64{2000, 3000}, []float64{7, 3}, xorchunk.MaxSamplesPerChunk)
	x, err := MergeChunks(append(append([]xorchunk.Chunk(nil), a...), b...))
	if err != nil {
		t.Fatal(err)
	}
	y, err := MergeChunks(append(append([]xorchunk.Chunk(nil), b...), a...))
	if err != nil {
		t.Fatal(err)
	}
	if len(x) != 1 || len(y) != 1 || !bytes.Equal(x[0].Data, y[0].Data) {
		t.Fatal("merged chunks depend on the fragments' order")
	}
	_, vs, _ := xorchunk.Decode(x[0].Data, nil, nil)
	if len(vs) != 3 || vs[1] != 7 {
		t.Fatalf("got %v, want the value (7) instead of the staleness marker", vs)
	}
}

// More runs than MaxFanIn are merged in intermediate passes; results and
// symbols must be identical to an in-memory sort.
func TestBoundedFanIn(t *testing.T) {
	old := MaxFanIn
	MaxFanIn = 4
	defer func() { MaxFanIn = old }()
	rnd := rand.New(rand.NewSource(7))
	var recs []Record
	for i := 0; i < 300; i++ {
		l := labels.FromStrings("__name__", fmt.Sprintf("m%d", rnd.Intn(60)), "pod", fmt.Sprintf("p%d", rnd.Intn(5)))
		ts := int64(rnd.Intn(100)) * 1000
		recs = append(recs, Record{Labels: l, Chunks: xorchunk.Encode(nil, []int64{ts}, []float64{float64(i)}, xorchunk.MaxSamplesPerChunk)})
	}
	run := func(budget int) (out []string, syms []string, runs int) {
		s := New(t.TempDir(), budget, true)
		defer s.Close()
		for _, r := range recs {
			if err := s.Add(r); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Symbols(func(x string) error { syms = append(syms, x); return nil }); err != nil {
			t.Fatal(err)
		}
		runs = s.runs // run files left after intermediate merges
		if err := s.Iterate(func(r Record) error {
			var parts []string
			for _, c := range r.Chunks {
				ts, vs, _ := xorchunk.Decode(c.Data, nil, nil)
				for i := range ts {
					parts = append(parts, fmt.Sprintf("%d=%g", ts[i], vs[i]))
				}
			}
			out = append(out, r.Labels.String()+" "+strings.Join(parts, ","))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out, syms, runs
	}
	wantOut, wantSyms, _ := run(1 << 30)
	gotOut, gotSyms, runs := run(1)
	if runs > MaxFanIn {
		t.Fatalf("%d runs left after intermediate merges, want <= %d", runs, MaxFanIn)
	}
	if strings.Join(gotOut, "\n") != strings.Join(wantOut, "\n") {
		t.Fatalf("spilled result differs from in-memory result")
	}
	if strings.Join(gotSyms, ",") != strings.Join(wantSyms, ",") {
		t.Fatalf("symbols differ:\n%v\n%v", gotSyms, wantSyms)
	}
}
