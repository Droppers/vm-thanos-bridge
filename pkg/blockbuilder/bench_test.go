package blockbuilder

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// BenchmarkBuild builds a 2h block from an export stream like VictoriaMetrics'
// (series in 3 fragments, mostly adjacent, some interleaved), without the
// export itself: coalescing, encoding, external sort, index and chunk writing.
func BenchmarkBuild(b *testing.B) {
	const (
		mint    = int64(1_700_006_400_000) // aligned to 2h
		maxt    = mint + 7_200_000
		nSeries = 20_000
	)
	rng := rand.New(rand.NewSource(1))
	type frag struct {
		lbls labels.Labels
		ts   []int64
		vs   []float64
	}
	var stream []frag
	samples := 0
	for s := range nSeries {
		lbls := labels.FromStrings("__name__", fmt.Sprintf("metric_%d", s%300),
			"container", "app", "endpoint", "http-metrics", "instance", fmt.Sprintf("10.0.%d.%d:8080", s%13, s%251),
			"job", "kubernetes-pods", "namespace", fmt.Sprintf("ns-%d", s%40), "node", fmt.Sprintf("node-%d", s%30),
			"pod", fmt.Sprintf("app-%d-7d9f8b6c5-x%d", s%500, s), "service", "app")
		t := mint + rng.Int63n(30_000)
		v := float64(rng.Intn(1000))
		for range 3 {
			f := frag{lbls: lbls}
			for range 80 {
				f.ts = append(f.ts, t+rng.Int63n(7)-3)
				t += 30_000
				switch s % 4 {
				case 0:
					f.vs = append(f.vs, 1)
				case 1:
					v += float64(rng.Intn(50))
					f.vs = append(f.vs, v)
				case 2:
					f.vs = append(f.vs, float64(200<<20+rng.Intn(1<<20)*4096))
				case 3:
					f.vs = append(f.vs, math.Round(rng.Float64()*1e6)/1e6)
				}
			}
			samples += len(f.ts)
			stream = append(stream, f)
		}
	}
	// Interleave a little, like VictoriaMetrics' export workers: swap some
	// fragments with one a few hundred positions further.
	for i := 0; i+500 < len(stream); i += 7 {
		j := i + rng.Intn(500)
		stream[i], stream[j] = stream[j], stream[i]
	}
	ext := labels.FromStrings("prometheus_replica", "bench")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, err := Build(context.Background(), log.NewNopLogger(), Options{Dir: b.TempDir(), ExternalLabels: ext}, mint, maxt,
			func(_ context.Context, fn func(*vm.Series) error) error {
				for _, f := range stream {
					if err := fn(&vm.Series{Labels: f.lbls, Timestamps: f.ts, Values: f.vs}); err != nil {
						return err
					}
				}
				return nil
			})
		if err != nil {
			b.Fatal(err)
		}
		if st.Series != nSeries {
			b.Fatalf("%d series", st.Series)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*samples), "ns/sample")
}
