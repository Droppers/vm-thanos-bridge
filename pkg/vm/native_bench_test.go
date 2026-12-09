package vm

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"testing"
)

// benchNativeStream returns a native export of nSeries series with 240 samples
// each (a 2h window at 30s), every series in 3 blocks, encoded the way
// VictoriaMetrics encodes typical scraped series; every 4th block has a
// duplicate timestamp.
func benchNativeStream(nSeries int) ([]byte, int) {
	rng := rand.New(rand.NewSource(1))
	var blocks [][2][]byte
	samples := 0
	for s := range nSeries {
		name := testMetricName(fmt.Sprintf("metric_%d", s%300),
			"container", "app", "endpoint", "http-metrics", "instance", fmt.Sprintf("10.0.%d.%d:8080", s%13, s%251),
			"job", "kubernetes-pods", "namespace", fmt.Sprintf("ns-%d", s%40), "node", fmt.Sprintf("node-%d", s%30),
			"pod", fmt.Sprintf("app-%d-7d9f8b6c5-x%d", s%500, s), "service", "app")
		t := int64(1_700_000_000_000)
		v := int64(rng.Intn(1000))
		for range 3 {
			ts := make([]int64, 80)
			ms := make([]int64, 80)
			for i := range ts {
				ts[i] = t + rng.Int63n(7) - 3
				t += 30_000
				switch s % 4 {
				case 0: // constant
					ms[i] = 1
				case 1: // counter
					v += int64(rng.Intn(50))
					ms[i] = v
				case 2: // bytes
					ms[i] = int64(200<<20 + rng.Intn(1<<20)*4096)
				case 3: // ratio with 6 decimals (scale -6)
					ms[i] = rng.Int63n(1_000_000)
				}
			}
			if len(blocks)%4 == 0 {
				// VictoriaMetrics keeps samples with the same timestamp (e.g. a
				// staleness marker next to the last value).
				ts[40] = ts[39]
			}
			valType, scale := byte(mtZSTDNearestDelta2), int64(0)
			switch s % 4 {
			case 0:
				valType = mtConst
			case 2, 3:
				valType = mtZSTDNearestDelta
			}
			if s%4 == 3 {
				scale = -6
			}
			blocks = append(blocks, [2][]byte{name, testBlock(ts, ms, scale, mtZSTDNearestDelta2, valType)})
			samples += len(ts)
		}
	}
	return testStream(0, 1, blocks...), samples
}

func BenchmarkNativeDecode(b *testing.B) {
	stream, samples := benchNativeStream(2000)
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d, err := newNativeDecoder()
		if err != nil {
			b.Fatal(err)
		}
		if err := d.decodeStream(context.Background(), bytes.NewReader(stream), func(*Series) error { return nil }); err != nil {
			b.Fatal(err)
		}
		d.close()
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*samples), "ns/sample")
}
