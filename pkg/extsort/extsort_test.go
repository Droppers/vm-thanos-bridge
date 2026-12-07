package extsort

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/prometheus/model/labels"

	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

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

// Duplicate timestamps across fragments: the record added last wins, with and
// without spilling.
func TestDuplicateTimestampsAreDeterministic(t *testing.T) {
	lset := labels.FromStrings("__name__", "m")
	for _, budget := range []int{1, 1 << 20} {
		s := New(t.TempDir(), budget, false)
		for _, v := range []float64{1, 2, 3} {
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
