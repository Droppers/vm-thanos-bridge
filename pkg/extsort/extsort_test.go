package extsort

import (
	"fmt"
	"math/rand"
	"path/filepath"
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
