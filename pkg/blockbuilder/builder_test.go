package blockbuilder

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

type sample struct {
	t int64
	v float64
}

func TestBuildRoundTrip(t *testing.T) {
	const (
		mint     = int64(1_700_000_000_000) - int64(1_700_000_000_000)%7_200_000
		maxt     = mint + 7_200_000
		nSeries  = 3000
		interval = int64(30_000)
	)
	rng := rand.New(rand.NewSource(42))

	// Expected data, keyed by label string.
	want := map[string][]sample{}
	type exported struct {
		lset labels.Labels
		ts   []int64
		vs   []float64
	}
	var stream []exported
	for i := 0; i < nSeries; i++ {
		lset := labels.FromStrings(
			"__name__", fmt.Sprintf("metric_%d", i%37),
			"instance", fmt.Sprintf("10.0.%d.%d:9100", i%11, i%251),
			"job", fmt.Sprintf("job-%d", i%5),
			"series", fmt.Sprint(i),
		)
		var ss []sample
		// Some samples outside the window to verify clipping.
		for ts := mint - 2*interval; ts < maxt+2*interval; ts += interval {
			v := rng.Float64() * 1000
			if i%97 == 0 && ts > mint+interval*100 {
				v = math.Float64frombits(value.StaleNaN)
			}
			ss = append(ss, sample{ts + int64(i%1000), v})
		}
		var inWin []sample
		for _, s := range ss {
			if s.t >= mint && s.t < maxt {
				inWin = append(inWin, s)
			}
		}
		// Split some series into two export lines (with overlap) to exercise duplicate merging.
		if i%50 == 0 {
			half := len(ss) / 2
			a, b := ss[:half+3], ss[half:]
			stream = append(stream, toExported(lset, a), toExported(lset, b))
		} else {
			stream = append(stream, toExported(lset, ss))
		}
		want[lset.String()] = inWin
	}
	rng.Shuffle(len(stream), func(i, j int) { stream[i], stream[j] = stream[j], stream[i] })

	dir := t.TempDir()
	ext := labels.FromStrings("prometheus_replica", "vm-0")
	st, err := Build(context.Background(), log.NewNopLogger(), Options{Dir: dir, RunBufferBytes: 256 << 10, ExternalLabels: ext}, mint, maxt,
		func(_ context.Context, fn func(*vm.Series) error) error {
			for _, e := range stream {
				if err := fn(&vm.Series{Labels: e.lset, Timestamps: e.ts, Values: e.vs}); err != nil {
					return err
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if st.Runs < 3 {
		t.Fatalf("expected several spill runs, got %d", st.Runs)
	}
	if st.Series != nSeries {
		t.Fatalf("series: got %d want %d", st.Series, nSeries)
	}
	if st.FragmentedSeries != nSeries/50 {
		t.Fatalf("fragmented: got %d want %d", st.FragmentedSeries, nSeries/50)
	}

	// meta.json as Thanos reads it (the real Thanos verifier/compactor runs in tools/backfill-compaction-test.sh).
	mf, err := os.Open(filepath.Join(st.Dir, MetaFilename))
	if err != nil {
		t.Fatal(err)
	}
	meta, err := ReadMeta(mf)
	mf.Close()
	if err != nil {
		t.Fatal(err)
	}
	if meta.Thanos.Labels["prometheus_replica"] != "vm-0" || meta.Compaction.Level != 1 || meta.MinTime != mint || meta.MaxTime != maxt ||
		meta.Stats.NumSeries != nSeries || len(meta.Thanos.SegmentFiles) == 0 || meta.Thanos.Source != SourceVMBridge {
		t.Fatalf("unexpected meta: %+v", meta)
	}

	// Read back with Prometheus' block reader.
	b, err := tsdb.OpenBlock(nil, st.Dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	q, err := tsdb.NewBlockQuerier(b, mint, maxt)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ss := q.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+"))
	got := 0
	for ss.Next() {
		s := ss.At()
		exp, ok := want[s.Labels().String()]
		if !ok {
			t.Fatalf("unexpected series %s", s.Labels())
		}
		it := s.Iterator(nil)
		i := 0
		for it.Next() == chunkenc.ValFloat {
			ts, v := it.At()
			if i >= len(exp) || ts != exp[i].t || math.Float64bits(v) != math.Float64bits(exp[i].v) {
				if !(i < len(exp) && ts == exp[i].t && value.IsStaleNaN(v) && value.IsStaleNaN(exp[i].v)) {
					t.Fatalf("series %s sample %d: got (%d,%v) want %+v", s.Labels(), i, ts, v, exp[min(i, len(exp)-1)])
				}
			}
			i++
		}
		if i != len(exp) {
			t.Fatalf("series %s: got %d samples want %d", s.Labels(), i, len(exp))
		}
		got++
	}
	if err := ss.Err(); err != nil {
		t.Fatal(err)
	}
	if got != nSeries {
		t.Fatalf("read %d series, want %d", got, nSeries)
	}
}

func toExported(lset labels.Labels, ss []sample) struct {
	lset labels.Labels
	ts   []int64
	vs   []float64
} {
	e := struct {
		lset labels.Labels
		ts   []int64
		vs   []float64
	}{lset: lset}
	for _, s := range ss {
		e.ts = append(e.ts, s.t)
		e.vs = append(e.vs, s.v)
	}
	return e
}
