package nativehist

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

const (
	step   = 15_000
	window = 3_600_000 // 1h windows keep the test small
)

// observe builds an exponential histogram of values, bucketed like Prometheus.
func observe(schema int32, zt float64, values []float64, scale float64) *histogram.FloatHistogram {
	pos, neg := map[int32]float64{}, map[int32]float64{}
	fh := &histogram.FloatHistogram{Schema: schema, ZeroThreshold: zt}
	for _, v := range values {
		fh.Count += scale
		fh.Sum += v * scale
		switch {
		case math.Abs(v) <= zt:
			fh.ZeroCount += scale
		case v > 0:
			pos[int32(math.Ceil(math.Log2(v)*math.Ldexp(1, int(schema))))] += scale
		default:
			neg[int32(math.Ceil(math.Log2(-v)*math.Ldexp(1, int(schema))))] += scale
		}
	}
	fh.PositiveSpans, fh.PositiveBuckets = spansOf(pos)
	fh.NegativeSpans, fh.NegativeBuckets = spansOf(neg)
	return fh
}

func spansOf(m map[int32]float64) ([]histogram.Span, []float64) {
	idx := slices.Sorted(maps.Keys(m))
	vals := make([]float64, len(idx))
	for i, k := range idx {
		vals[i] = m[k]
	}
	return spansAppend(nil, idx), vals
}

// vmSplit is what VictoriaMetrics stores for one native histogram sample:
// _count, _sum and a _bucket per non-empty bucket (lib/prompb appendTimeSeries).
func vmSplit(fh *histogram.FloatHistogram) map[string]float64 {
	out := map[string]float64{"count": fh.Count, "sum": fh.Sum}
	if fh.ZeroCount > 0 {
		out[formatVMRange(-fh.ZeroThreshold, fh.ZeroThreshold)] = fh.ZeroCount
	}
	for _, side := range []struct {
		spans   []histogram.Span
		buckets []float64
		neg     bool
	}{{fh.PositiveSpans, fh.PositiveBuckets, false}, {fh.NegativeSpans, fh.NegativeBuckets, true}} {
		var idx int32
		k := 0
		for _, s := range side.spans {
			idx += s.Offset
			for range s.Length {
				if c := side.buckets[k]; c > 0 {
					out[vmRWBucket(fh.Schema, idx, side.neg)] = c
				}
				idx++
				k++
			}
		}
	}
	return out
}

// series accumulates component series as VictoriaMetrics would export them.
type series struct {
	ts []int64
	vs []float64
}

type comps map[string]*series // key: count, sum or the vmrange

func (c comps) add(t int64, kv map[string]float64) {
	for k, v := range kv {
		s := c[k]
		if s == nil {
			s = &series{}
			c[k] = s
		}
		s.ts = append(s.ts, t)
		s.vs = append(s.vs, v)
	}
}

func (c comps) labelsOf(key, name string, extra ...string) labels.Labels {
	switch key {
	case "count":
		return labels.FromStrings(append([]string{"__name__", name + "_count"}, extra...)...)
	case "sum":
		return labels.FromStrings(append([]string{"__name__", name + "_sum"}, extra...)...)
	}
	return labels.FromStrings(append([]string{"__name__", name + "_bucket", "vmrange", key}, extra...)...)
}

// offer passes the components in random order, in random fragments, clipped to [mint, maxt).
func (c comps) offer(t *testing.T, a *Assembler, rng *rand.Rand, name string, mint, maxt int64, extra ...string) {
	t.Helper()
	keys := slices.Sorted(maps.Keys(c))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	for _, k := range keys {
		s := c[k]
		lo, _ := slices.BinarySearch(s.ts, mint)
		hi, _ := slices.BinarySearch(s.ts, maxt)
		ts, vs := s.ts[lo:hi], s.vs[lo:hi]
		for len(ts) > 0 {
			n := min(len(ts), 1+rng.IntN(300))
			if err := a.Offer(c.labelsOf(k, name, extra...), ts[:n], vs[:n]); err != nil {
				t.Fatal(err)
			}
			ts, vs = ts[n:], vs[n:]
		}
	}
}

type built struct {
	lset    labels.Labels
	chunks  []xorchunk.Chunk
	samples int
}

func finish(t *testing.T, a *Assembler) map[string]built {
	t.Helper()
	out := map[string]built{}
	if err := a.Finish(func(l labels.Labels, chks []xorchunk.Chunk, n int) error {
		if _, dup := out[l.String()]; dup {
			return fmt.Errorf("%s emitted twice", l)
		}
		out[l.String()] = built{l, chks, n}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

type sample struct {
	t  int64
	fh *histogram.FloatHistogram
}

func decode(t *testing.T, chks []xorchunk.Chunk) []sample {
	t.Helper()
	var out []sample
	for i, c := range chks {
		if i > 0 && c.MinTime <= chks[i-1].MaxTime {
			t.Fatalf("chunk %d overlaps the previous one", i)
		}
		if floorTo(c.MinTime, window) != floorTo(c.MaxTime, window) {
			t.Fatalf("chunk %d crosses a window boundary: %d..%d", i, c.MinTime, c.MaxTime)
		}
		ch, err := chunkenc.FromData(c.Encoding(), c.Data)
		if err != nil {
			t.Fatal(err)
		}
		limit := xorchunk.MaxSamplesPerChunk
		if isCustom(t, ch) {
			limit = maxCustomBucketSamplesPerChunk
		}
		if ch.NumSamples() > limit {
			t.Fatalf("chunk %d has %d samples", i, ch.NumSamples())
		}
		it := ch.Iterator(nil)
		first := true
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			var ts int64
			var fh *histogram.FloatHistogram
			switch vt {
			case chunkenc.ValHistogram:
				var h *histogram.Histogram
				ts, h = it.AtHistogram(nil)
				fh = h.ToFloat(nil)
			case chunkenc.ValFloatHistogram:
				ts, fh = it.AtFloatHistogram(nil)
			default:
				t.Fatalf("unexpected value type %v", vt)
			}
			if first && ts != c.MinTime {
				t.Fatalf("chunk %d starts at %d, meta says %d", i, ts, c.MinTime)
			}
			first = false
			out = append(out, sample{ts, fh})
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		if last := out[len(out)-1].t; last != c.MaxTime {
			t.Fatalf("chunk %d ends at %d, meta says %d", i, last, c.MaxTime)
		}
	}
	return out
}

func isCustom(t *testing.T, ch chunkenc.Chunk) bool {
	it := ch.Iterator(nil)
	if it.Next() == chunkenc.ValNone {
		t.Fatal("empty chunk")
	}
	_, fh := it.AtFloatHistogram(nil)
	return fh.UsesCustomBuckets()
}

// bucketsOf maps (lower, upper] to the count of every non-empty bucket, the zero bucket included.
func bucketsOf(fh *histogram.FloatHistogram) map[[2]float64]float64 {
	out := map[[2]float64]float64{}
	for it := fh.AllBucketIterator(); it.Next(); {
		if b := it.At(); b.Count > 0 {
			out[[2]float64{b.Lower, b.Upper}] = b.Count
		}
	}
	return out
}

func sameFloat(a, b float64) bool { return a == b || (math.IsNaN(a) && math.IsNaN(b)) }

func checkSample(t *testing.T, ts int64, want, got *histogram.FloatHistogram) {
	t.Helper()
	if value.IsStaleNaN(want.Sum) {
		if !value.IsStaleNaN(got.Sum) {
			t.Fatalf("t=%d: want a staleness marker, got %s", ts, got)
		}
		return
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("t=%d: invalid histogram %s: %v", ts, got, err)
	}
	if want.ZeroCount == 0 {
		// VictoriaMetrics doesn't keep the threshold of an empty zero bucket;
		// it only shows in how bucket iterators clip the lowest buckets.
		want = want.Copy()
		want.ZeroThreshold = got.ZeroThreshold
	}
	wb, gb := bucketsOf(want), bucketsOf(got)
	if len(wb) > 0 && got.Schema != want.Schema {
		t.Fatalf("t=%d: schema %d, want %d", ts, got.Schema, want.Schema)
	}
	if got.Count != want.Count || !sameFloat(got.Sum, want.Sum) || got.ZeroCount != want.ZeroCount || !maps.Equal(wb, gb) {
		var diff []string
		for k, v := range wb {
			if gb[k] != v {
				diff = append(diff, fmt.Sprintf("%v: got %v want %v", k, gb[k], v))
			}
		}
		for k, v := range gb {
			if _, ok := wb[k]; !ok {
				diff = append(diff, fmt.Sprintf("%v: got %v, not wanted", k, v))
			}
		}
		t.Fatalf("t=%d: count %v/%v sum %v/%v zero %v/%v bucket diffs %v\n got %s\nwant %s", ts, got.Count, want.Count, got.Sum, want.Sum,
			got.ZeroCount, want.ZeroCount, diff, got, want)
	}
	if want.ZeroCount > 0 && got.ZeroThreshold != want.ZeroThreshold {
		t.Fatalf("t=%d: zero threshold %g, want %g", ts, got.ZeroThreshold, want.ZeroThreshold)
	}
}

// TestExponentialRoundTrip splits native histograms exactly like
// VictoriaMetrics, rebuilds them and compares every sample.
func TestExponentialRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var vals []float64
	obs := func(n int, f func() float64) {
		for range n {
			vals = append(vals, f())
		}
	}
	lat := func() float64 { return math.Exp(rng.NormFloat64()*1.5 - 3) }
	want := map[int64]*histogram.FloatHistogram{}
	c := comps{}
	add := func(ts int64, fh *histogram.FloatHistogram) {
		want[ts] = fh
		c.add(ts, vmSplit(fh))
	}
	stale := &histogram.FloatHistogram{Sum: math.Float64frombits(value.StaleNaN)}
	for ts := int64(0); ts < 3*window; ts += step {
		switch {
		case ts < 30*60_000: // schema 3, Prometheus' default zero threshold
			obs(5, lat)
			obs(1, func() float64 { return 0 })
			add(ts, observe(3, math.Ldexp(1, -128), vals, 1))
		case ts < 35*60_000: // counter reset, negative values
			if ts == 30*60_000 {
				vals = nil
			}
			obs(2, func() float64 { return -lat() })
			add(ts, observe(3, math.Ldexp(1, -128), vals, 1))
		case ts < 70*60_000: // resolution reduced to schema 1, across the first window boundary
			obs(3, lat)
			add(ts, observe(1, math.Ldexp(1, -128), vals, 1))
		case ts < 80*60_000: // reset to an empty histogram: only _count and _sum
			if ts == 70*60_000 {
				vals = nil
			}
			add(ts, observe(1, math.Ldexp(1, -128), nil, 1))
		case ts == 80*60_000:
			want[ts] = stale
			c.add(ts, map[string]float64{"count": 0, "sum": stale.Sum}) // what VictoriaMetrics keeps of it
		default: // schema 0, zero threshold 0.001, fractional counts (float histograms)
			obs(4, func() float64 { return (rng.Float64() - 0.3) * 0.004 })
			add(ts, observe(0, 0.001, vals, 0.5))
		}
	}

	a := NewAssembler(context.Background(), Exponential, map[string]struct{}{"rpc": {}}, t.TempDir(), 1<<20, window)
	defer a.Close()
	c.offer(t, a, rng, "rpc", 0, math.MaxInt64, "job", "x")
	// A plain series that isn't a histogram component, and a classic histogram's _count.
	if err := a.Offer(labels.FromStrings("__name__", "other_count", "job", "x"), []int64{0}, []float64{1}); err != nil {
		t.Fatal(err)
	}
	out := finish(t, a)
	if len(out) != 1 {
		t.Fatalf("got %d histograms, want 1: %v", len(out), slices.Collect(maps.Keys(out)))
	}
	b := out[`{__name__="rpc", job="x"}`]
	got := decode(t, b.chunks)
	if len(got) != b.samples || len(got) != len(want) {
		t.Fatalf("got %d samples (emit said %d), want %d", len(got), b.samples, len(want))
	}
	for _, s := range got {
		checkSample(t, s.t, want[s.t], s.fh)
	}
	// Windows with whole counts only use integer histogram chunks, the others
	// (fractional counts from 80m on) float histogram chunks.
	for _, ch := range b.chunks {
		wantEnc := chunkenc.EncHistogram
		if ch.MinTime >= window {
			wantEnc = chunkenc.EncFloatHistogram
		}
		if ch.Encoding() != wantEnc {
			t.Errorf("chunk %d..%d: encoding %s, want %s", ch.MinTime, ch.MaxTime, ch.Encoding(), wantEnc)
		}
	}
	if a.Stats.SkippedSamples != 0 || a.Stats.Series != 3 {
		t.Errorf("stats %+v, want 3 series-windows and no skipped samples", a.Stats)
	}
}

// TestDeterministic: the chunks of a window don't depend on the order and
// fragmentation of the export, or on other windows being in it (a block
// holds one window, a live export several).
func TestDeterministic(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	c := comps{}
	var vals []float64
	for ts := int64(0); ts < 3*window; ts += step {
		for range 3 {
			vals = append(vals, math.Exp(rng.NormFloat64()))
		}
		c.add(ts, vmSplit(observe(2, math.Ldexp(1, -128), vals, 1)))
	}
	build := func(mint, maxt int64, seed uint64) map[string]built {
		a := NewAssembler(context.Background(), Exponential, map[string]struct{}{"h": {}}, t.TempDir(), 4<<10, window) // tiny buffer: spills
		defer a.Close()
		c.offer(t, a, rand.New(rand.NewPCG(seed, seed)), "h", mint, maxt)
		return finish(t, a)
	}
	full := build(0, 3*window, 1)[`{__name__="h"}`].chunks
	again := build(0, 3*window, 2)[`{__name__="h"}`].chunks
	middle := build(window, 2*window, 3)[`{__name__="h"}`].chunks
	if !slices.EqualFunc(full, again, chunkEqual) {
		t.Fatal("same data in another order gave different chunks")
	}
	var inMiddle []xorchunk.Chunk
	for _, ch := range full {
		if ch.MinTime >= window && ch.MaxTime < 2*window {
			inMiddle = append(inMiddle, ch)
		}
	}
	if len(inMiddle) == 0 || !slices.EqualFunc(inMiddle, middle, chunkEqual) {
		t.Fatalf("one window alone gave different chunks than in a longer export (%d vs %d chunks)", len(middle), len(inMiddle))
	}
}

func chunkEqual(a, b xorchunk.Chunk) bool {
	return a.MinTime == b.MinTime && a.MaxTime == b.MaxTime && a.Enc == b.Enc && bytes.Equal(a.Data, b.Data)
}

// TestVictoriaMetricsRoundTrip rebuilds VictoriaMetrics/metrics histograms as
// native histograms with custom buckets.
func TestVictoriaMetricsRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	ranges := make([]string, len(vmRangeIndex))
	for s, i := range vmRangeIndex {
		ranges[i] = s
	}
	counts := map[int32]float64{}
	c := comps{}
	want := map[int64]map[int32]float64{}
	sum := 0.0
	for ts := int64(0); ts < 2*window; ts += step {
		for range 1 + rng.IntN(5) {
			i := int32(150 + rng.IntN(60))
			if rng.IntN(50) == 0 {
				i = int32(rng.IntN(488)) // anywhere, including the lower and upper bucket
			}
			counts[i]++
			sum += 1.5
		}
		kv := map[string]float64{"sum": sum}
		total := 0.0
		for i, n := range counts {
			kv[ranges[i]] = n
			total += n
		}
		kv["count"] = total
		c.add(ts, kv)
		want[ts] = maps.Clone(counts)
	}
	a := NewAssembler(context.Background(), VictoriaMetrics, map[string]struct{}{"vm_rows_read_per_query": {}}, t.TempDir(), 1<<20, window)
	defer a.Close()
	c.offer(t, a, rng, "vm_rows_read_per_query", 0, math.MaxInt64, "instance", "vm:8428")
	out := finish(t, a)
	b, ok := out[`{__name__="vm_rows_read_per_query", instance="vm:8428"}`]
	if !ok || len(out) != 1 {
		t.Fatalf("got %v", slices.Collect(maps.Keys(out)))
	}
	got := decode(t, b.chunks)
	if len(got) != len(want) {
		t.Fatalf("got %d samples, want %d", len(got), len(want))
	}
	for _, s := range got {
		if s.fh.Schema != histogram.CustomBucketsSchema || !slices.Equal(s.fh.CustomValues, vmCustomValues) {
			t.Fatalf("t=%d: schema %d with %d custom values", s.t, s.fh.Schema, len(s.fh.CustomValues))
		}
		if err := s.fh.Validate(); err != nil {
			t.Fatalf("t=%d: %v", s.t, err)
		}
		gotCounts := map[int32]float64{}
		for it := s.fh.PositiveBucketIterator(); it.Next(); {
			bk := it.At()
			if bk.Count == 0 {
				continue // spans of a chunk cover every bucket used in it
			}
			i, _ := slices.BinarySearch(vmCustomValues, bk.Upper) // +Inf: the overflow bucket, index 487
			gotCounts[int32(i)] = bk.Count
		}
		if !maps.Equal(gotCounts, want[s.t]) {
			t.Fatalf("t=%d: buckets %v, want %v", s.t, gotCounts, want[s.t])
		}
	}
	for _, ch := range b.chunks {
		if ch.Encoding() != chunkenc.EncHistogram {
			t.Fatalf("encoding %s, want integer histograms", ch.Encoding())
		}
	}
}

func TestSkipped(t *testing.T) {
	expBucket := vmRWBucket(0, 1, false)
	ts, ones := []int64{0, step}, []float64{1, 1}
	for name, tc := range map[string]struct {
		series  []labels.Labels
		layouts Layouts
		check   func(Stats) bool
	}{
		"mixed layouts": {[]labels.Labels{
			labels.FromStrings("__name__", "h_bucket", "vmrange", expBucket),
			labels.FromStrings("__name__", "h_bucket", "vmrange", "8.799e-01...1.000e+00"),
		}, Exponential | VictoriaMetrics, func(s Stats) bool { return s.SkippedSeries == 1 }},
		"layout not enabled": {[]labels.Labels{
			labels.FromStrings("__name__", "h_bucket", "vmrange", "8.799e-01...1.000e+00"),
		}, Exponential, func(s Stats) bool { return s.SkippedSeries == 1 }},
		"plain series with the histogram's labels": {[]labels.Labels{
			labels.FromStrings("__name__", "h_bucket", "vmrange", expBucket),
			labels.FromStrings("__name__", "h"),
		}, Exponential, func(s Stats) bool { return s.Collisions == 1 }},
		"classic histogram": {[]labels.Labels{
			labels.FromStrings("__name__", "h_bucket", "le", "1"),
		}, Exponential, func(s Stats) bool { return s.SkippedSeries == 1 }},
	} {
		t.Run(name, func(t *testing.T) {
			a := NewAssembler(context.Background(), tc.layouts, map[string]struct{}{"h": {}}, t.TempDir(), 1<<20, window)
			defer a.Close()
			for _, l := range append(tc.series, labels.FromStrings("__name__", "h_count"), labels.FromStrings("__name__", "h_sum")) {
				if err := a.Offer(l, ts, ones); err != nil {
					t.Fatal(err)
				}
			}
			if out := finish(t, a); len(out) != 0 || !tc.check(a.Stats) {
				t.Fatalf("built %d histograms, stats %+v", len(out), a.Stats)
			}
		})
	}
}

// TestZeroThresholdInference: VictoriaMetrics drops empty zero buckets (and
// with them the threshold). After a counter reset at a window start the first
// zero observation comes later; every sample must still get the producer's
// threshold, and it may only decrease where the counter resets.
func TestZeroThresholdInference(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 9))
	c := comps{}
	want := map[int64]*histogram.FloatHistogram{}
	var vals []float64
	for ts := int64(0); ts < 3*window; ts += step {
		if ts%window == 0 {
			vals = nil // reset at every window start
		}
		v := rng.NormFloat64() * 0.05
		if ts%window < 10*60_000 {
			v = 0.0015 + rng.Float64()*0.1 // no zero observation in the first 10 minutes
		}
		vals = append(vals, v)
		fh := observe(0, 0.001, vals, 1)
		want[ts] = fh
		c.add(ts, vmSplit(fh))
	}
	a := NewAssembler(context.Background(), Exponential, map[string]struct{}{"z": {}}, t.TempDir(), 1<<20, window)
	defer a.Close()
	c.offer(t, a, rng, "z", 0, math.MaxInt64)
	got := decode(t, finish(t, a)[`{__name__="z"}`].chunks)
	if len(got) != len(want) {
		t.Fatalf("got %d samples, want %d", len(got), len(want))
	}
	for i, s := range got {
		if s.fh.ZeroThreshold != 0.001 {
			t.Fatalf("t=%d: zero threshold %g, want 0.001", s.t, s.fh.ZeroThreshold)
		}
		if i > 0 && s.fh.DetectReset(got[i-1].fh) != (s.t%window == 0) {
			t.Fatalf("t=%d: counter reset detected %v", s.t, !(s.t%window == 0))
		}
		checkSample(t, s.t, want[s.t], s.fh)
	}
}

// TestMissingSum: OpenTelemetry histograms with negative values have no sum.
func TestMissingSum(t *testing.T) {
	a := NewAssembler(context.Background(), Exponential, map[string]struct{}{"h": {}}, t.TempDir(), 1<<20, window)
	defer a.Close()
	for _, l := range []labels.Labels{
		labels.FromStrings("__name__", "h_bucket", "vmrange", vmRWBucket(0, -2, true)),
		labels.FromStrings("__name__", "h_count"),
	} {
		if err := a.Offer(l, []int64{0, step}, []float64{2, 3}); err != nil {
			t.Fatal(err)
		}
	}
	out := finish(t, a)
	got := decode(t, out[`{__name__="h"}`].chunks)
	if len(got) != 2 || !math.IsNaN(got[1].fh.Sum) || got[1].fh.Count != 3 {
		t.Fatalf("got %v", got)
	}
}

func BenchmarkAssemble(b *testing.B) {
	// 200 histograms x 20 buckets x 2h at 15s: a busy VictoriaMetrics' own histograms.
	rng := rand.New(rand.NewPCG(7, 8))
	ranges := make([]string, len(vmRangeIndex))
	for s, i := range vmRangeIndex {
		ranges[i] = s
	}
	type ser struct {
		l  labels.Labels
		ts []int64
		vs []float64
	}
	var input []ser
	samples := 0
	for h := range 200 {
		n := 2 * 3600 / 15
		ts := make([]int64, n)
		for i := range ts {
			ts[i] = int64(i) * step
		}
		total := make([]float64, n)
		for k := range 20 {
			vs := make([]float64, n)
			v := 0.0
			for i := range vs {
				v += float64(rng.IntN(3))
				vs[i] = v
				total[i] += v
			}
			input = append(input, ser{labels.FromStrings("__name__", "vm_h_bucket", "path", fmt.Sprint(h), "vmrange", ranges[150+k]), ts, vs})
			samples += n
		}
		input = append(input, ser{labels.FromStrings("__name__", "vm_h_count", "path", fmt.Sprint(h)), ts, total},
			ser{labels.FromStrings("__name__", "vm_h_sum", "path", fmt.Sprint(h)), ts, total})
		samples += 2 * n
	}
	dir := b.TempDir()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		a := NewAssembler(context.Background(), VictoriaMetrics, map[string]struct{}{"vm_h": {}}, dir, 64<<20, 2*window)
		for _, s := range input {
			if err := a.Offer(s.l, s.ts, s.vs); err != nil {
				b.Fatal(err)
			}
		}
		if err := a.Finish(func(labels.Labels, []xorchunk.Chunk, int) error { return nil }); err != nil {
			b.Fatal(err)
		}
		_ = a.Close()
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(samples), "ns/input-sample")
}
