// Package verify battle-tests the bridge against independent paths to the same
// data: a differential fuzzer compares random StoreAPI requests answered by the
// bridge code (against VictoriaMetrics) and by Thanos Store Gateway (against the
// blocks the bridge uploaded), and query checks compare Thanos Query with Query
// Frontend and with a reference stack (Prometheus + sidecar).
package verify

import (
	"fmt"
	"io"
	"math"
	"slices"
	"sort"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/grpc"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
)

// Mismatch kinds (counted per series or per sample, see Result).
const (
	KindMissingInBridge = "missing_in_bridge"  // series only in the reference
	KindExtraInBridge   = "extra_in_bridge"    // series only in the bridge
	KindStoreOnly       = "samples_store_only" // samples only in the reference
	KindBridgeOnly      = "samples_bridge_only"
	KindValueDiffers    = "value_differs"          // same timestamp, values more than a few ULP apart
	KindChunksBounds    = "chunks_cut_differently" // same samples, chunks start/end elsewhere
	KindChunksDiffer    = "chunks_differ"          // same bounds, different samples outside the range
	KindConflict        = "conflicting_dupes"      // one side has two values for a timestamp
	KindUnsorted        = "unsorted"               // bridge response not sorted by labels
	KindDuplicate       = "duplicate_series"       // bridge sent a series twice
	KindBadHash         = "bad_chunk_hash"         // chunk hash is not xxhash64(data)
	KindLimit           = "limit"                  // wrong number of results for a limit
	KindErrorBridge     = "error_bridge"           // the bridge failed where the reference did not

	// Informational (expected differences).
	InfoExtraSkipChunks = "skipchunks_extra_series" // VictoriaMetrics' series index has day granularity
	InfoExtraLabels     = "labels_extra"            // same for label names/values
	InfoStoreUnsorted   = "store_unsorted"          // Store Gateway's order after adding external labels
	InfoEmptySeries     = "series_without_samples"  // chunks overlap the range, no sample inside it
	// VictoriaMetrics stores values as decimal mantissa + exponent shared per storage block;
	// background merges can change the exponent and thereby the float64 by an ULP or two.
	InfoValueULP  = "value_ulp"  // samples a few ULP apart
	InfoChunksULP = "chunks_ulp" // chunks that differ only by such samples
	// The decimal mantissa has ~12 significant digits relative to the storage block, so
	// values much smaller than their block's (e.g. 1e-16 noise of recording rules) lose
	// digits when a merge changes the block.
	InfoValuePrecision = "value_precision"
	// Store Gateway can send a series twice when adding external labels changes the order
	// of a block's series (its deduplicator only merges adjacent ones); Thanos Query
	// re-sorts and merges them. Its limit then counts responses, not series.
	InfoStoreDuplicates = "store_duplicate_series"
	InfoLimitOther      = "limit_other_series" // available series a limited response left out
)

// withinPrecision reports whether two values agree within VictoriaMetrics'
// storage precision: 12 significant digits, or both numerically zero (< 1e-12).
func withinPrecision(a, b uint64) bool {
	x, y := math.Float64frombits(a), math.Float64frombits(b)
	if math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) {
		return false
	}
	m := max(math.Abs(x), math.Abs(y))
	return m < 1e-12 || math.Abs(x-y) <= 1e-12*m
}

// maxULP is the largest float64 distance counted as VictoriaMetrics' rounding.
const maxULP = 4

type sample struct {
	t int64
	v uint64 // value bits (stale markers and NaNs compare exactly)
}

// decodedSeries is one series of a Series() response, restricted to [mint, maxt].
type decodedSeries struct {
	lset      labels.Labels
	samples   []sample
	conflicts int
	chunks    map[chunkRef]rawChunk // chunks overlapping [mint, maxt] by bounds
}

type chunkRef struct {
	minT, maxT int64
	hash       uint64
}

type rawChunk struct {
	enc  chunkenc.Encoding
	data []byte
}

var chunkEncodings = map[thanospb.Chunk_Encoding]chunkenc.Encoding{
	thanospb.Chunk_XOR:             chunkenc.EncXOR,
	thanospb.Chunk_HISTOGRAM:       chunkenc.EncHistogram,
	thanospb.Chunk_FLOAT_HISTOGRAM: chunkenc.EncFloatHistogram,
}

// seriesSet is a decoded Series() response.
type seriesSet struct {
	order     []string // series keys in response order
	series    map[string]*decodedSeries
	unsorted  int
	dups      int
	badHash   int
	empty     int // series with chunks but no sample in [mint, maxt] (dropped)
	samples   int
	responses int
}

func zlabels(ls []*labelpb.Label) labels.Labels {
	b := labels.NewScratchBuilder(len(ls))
	for _, l := range ls {
		b.Add(l.GetName(), l.GetValue())
	}
	b.Sort()
	return b.Labels()
}

// collectSeries reads a Series() stream completely and decodes it.
func collectSeries(stream grpc.ServerStreamingClient[thanospb.SeriesResponse], mint, maxt int64, skipChunks bool) (*seriesSet, error) {
	set := &seriesSet{series: map[string]*decodedSeries{}}
	var prev labels.Labels
	first := true
	add := func(s *thanospb.Series) error {
		lset := zlabels(s.GetLabels())
		key := lset.String()
		if !first {
			switch c := labels.Compare(prev, lset); {
			case c == 0:
				set.dups++
			case c > 0:
				set.unsorted++
			}
		}
		first, prev = false, lset
		d := set.series[key]
		if d == nil {
			d = &decodedSeries{lset: lset, chunks: map[chunkRef]rawChunk{}}
			set.series[key] = d
			set.order = append(set.order, key)
		}
		if skipChunks {
			return nil
		}
		for _, c := range s.GetChunks() {
			raw := c.GetRaw()
			if raw == nil {
				return fmt.Errorf("series %s: chunk without raw data", key)
			}
			enc, ok := chunkEncodings[raw.GetType()]
			if !ok {
				return fmt.Errorf("series %s: unsupported chunk encoding %v", key, raw.GetType())
			}
			h := xxhash.Sum64(raw.GetData())
			if raw.GetHash() != 0 && raw.GetHash() != h {
				set.badHash++
			}
			if c.GetMaxTime() >= mint && c.GetMinTime() <= maxt {
				d.chunks[chunkRef{c.GetMinTime(), c.GetMaxTime(), h}] = rawChunk{enc, raw.GetData()}
			}
			all, err := decodeSamples(enc, raw.GetData())
			if err != nil {
				return fmt.Errorf("series %s: %w", key, err)
			}
			for _, smp := range all {
				if smp.t >= mint && smp.t <= maxt {
					d.samples = append(d.samples, smp)
				}
			}
		}
		return nil
	}
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		set.responses++
		if w := resp.GetWarning(); w != "" {
			return nil, fmt.Errorf("warning: %s", w)
		}
		if s := resp.GetSeries(); s != nil {
			if err := add(s); err != nil {
				return nil, err
			}
		}
		for _, s := range resp.GetBatch().GetSeries() {
			if err := add(s); err != nil {
				return nil, err
			}
		}
	}
	for key, d := range set.series {
		d.samples, d.conflicts = normalize(d.samples)
		set.samples += len(d.samples)
		if !skipChunks && len(d.samples) == 0 {
			// Chunks overlapping the range without a sample inside it (e.g. a scrape
			// gap around a short range): not a difference in the data.
			delete(set.series, key)
			set.empty++
		}
	}
	if set.empty > 0 {
		order := set.order[:0]
		for _, k := range set.order {
			if _, ok := set.series[k]; ok {
				order = append(order, k)
			}
		}
		set.order = order
	}
	return set, nil
}

// normalize sorts samples by time and drops exact duplicates (overlapping
// chunks, e.g. of two blocks). Two different values for one timestamp are
// counted as a conflict; the first one is kept.
func normalize(ss []sample) ([]sample, int) {
	sort.SliceStable(ss, func(i, j int) bool { return ss[i].t < ss[j].t })
	out, conflicts := ss[:0], 0
	for i, s := range ss {
		if i > 0 && s.t == out[len(out)-1].t {
			if s.v != out[len(out)-1].v {
				conflicts++
			}
			continue
		}
		out = append(out, s)
	}
	return out, conflicts
}

// Diff is an example of a difference, for logs and the /mismatches page.
type Diff struct {
	Kind   string `json:"kind"`
	Series string `json:"series,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// Result is the outcome of one comparison.
type Result struct {
	Series     int            `json:"series"`  // series compared
	Samples    int            `json:"samples"` // samples compared
	Mismatches map[string]int `json:"mismatches,omitempty"`
	Info       map[string]int `json:"info,omitempty"`
	Examples   []Diff         `json:"examples,omitempty"`
}

const maxExamples = 8

func newResult() *Result { return &Result{Mismatches: map[string]int{}, Info: map[string]int{}} }

func (r *Result) mismatch(kind, series string, n int, format string, args ...any) {
	if n <= 0 {
		return
	}
	r.Mismatches[kind] += n
	if len(r.Examples) < maxExamples {
		r.Examples = append(r.Examples, Diff{Kind: kind, Series: series, Detail: fmt.Sprintf(format, args...)})
	}
}

func (r *Result) info(kind string, n int) {
	if n > 0 {
		r.Info[kind] += n
	}
}

// OK reports whether no mismatch was found.
func (r *Result) OK() bool { return len(r.Mismatches) == 0 }

func (r *Result) merge(o *Result) {
	r.Series += o.Series
	r.Samples += o.Samples
	for k, v := range o.Mismatches {
		r.Mismatches[k] += v
	}
	for k, v := range o.Info {
		r.Info[k] += v
	}
	for _, e := range o.Examples {
		if len(r.Examples) < maxExamples {
			r.Examples = append(r.Examples, e)
		}
	}
}

// compareSeries compares a Series() response of the bridge (cand) with the
// reference's (ref) for the same request without limit.
func compareSeries(ref, cand *seriesSet, skipChunks bool) *Result {
	r := newResult()
	checkResponse(r, ref, cand)
	for _, key := range ref.order {
		rs := ref.series[key]
		cs, ok := cand.series[key]
		if !ok {
			r.mismatch(KindMissingInBridge, key, 1, "%d samples in the reference", len(rs.samples))
			continue
		}
		r.Series++
		if !skipChunks {
			compareSeriesData(r, key, rs, cs)
		}
	}
	for _, key := range cand.order {
		if _, ok := ref.series[key]; ok {
			continue
		}
		if skipChunks {
			r.info(InfoExtraSkipChunks, 1)
		} else {
			r.mismatch(KindExtraInBridge, key, 1, "%d samples in the bridge", len(cand.series[key].samples))
		}
	}
	return r
}

// compareLimited compares the bridge's response to a request with a limit (cand)
// with the reference's complete response to the same request without limit
// (refFull): every returned series must be in the reference with the same data,
// and the bridge must return min(limit, available) series. Store Gateway's own
// limited responses can't be compared: it applies the limit per block before
// merging blocks, so a series it returns can lack the samples of blocks where it
// was not among the first ones.
func compareLimited(refFull, cand *seriesSet, skipChunks bool, limit int) *Result {
	r := newResult()
	checkResponse(r, refFull, cand)
	// Series with chunks in the range but no sample inside it were dropped from
	// both sets (series_without_samples); the bridge's limit counts them.
	returned, available := len(cand.series)+cand.empty, len(refFull.series)+refFull.empty
	if returned > limit || returned < min(limit, available) {
		r.mismatch(KindLimit, "", 1, "limit %d: bridge returned %d series, %d available", limit, returned, available)
	}
	for _, key := range cand.order {
		cs := cand.series[key]
		rs, ok := refFull.series[key]
		switch {
		case !ok && skipChunks:
			r.info(InfoExtraSkipChunks, 1)
		case !ok:
			r.mismatch(KindExtraInBridge, key, 1, "%d samples in the bridge", len(cs.samples))
		default:
			r.Series++
			if !skipChunks {
				compareSeriesData(r, key, rs, cs)
			}
		}
	}
	r.info(InfoLimitOther, len(refFull.series)-r.Series) // left out by the limit
	return r
}

// checkResponse checks properties of the bridge's response itself.
func checkResponse(r *Result, ref, cand *seriesSet) {
	r.mismatch(KindUnsorted, "", cand.unsorted, "%d series out of order", cand.unsorted)
	r.mismatch(KindDuplicate, "", cand.dups, "%d series sent more than once", cand.dups)
	r.mismatch(KindBadHash, "", cand.badHash+ref.badHash, "bridge %d, reference %d", cand.badHash, ref.badHash)
	r.info(InfoStoreUnsorted, ref.unsorted)
	r.info(InfoStoreDuplicates, ref.dups)
	r.info(InfoEmptySeries, ref.empty+cand.empty)
}

// compareSeriesData compares the samples and chunks of one series.
func compareSeriesData(r *Result, key string, rs, cs *decodedSeries) {
	r.mismatch(KindConflict, key, rs.conflicts, "reference has %d timestamps with two values", rs.conflicts)
	r.mismatch(KindConflict, key, cs.conflicts, "bridge has %d timestamps with two values", cs.conflicts)
	d := compareSamples(rs.samples, cs.samples)
	r.Samples += len(rs.samples)
	r.mismatch(KindStoreOnly, key, d.storeOnly, "%d samples only in the reference, first difference %s", d.storeOnly, d.first)
	r.mismatch(KindBridgeOnly, key, d.bridgeOnly, "%d samples only in the bridge, first difference %s", d.bridgeOnly, d.first)
	r.mismatch(KindValueDiffers, key, d.differs, "%d samples differ, first difference %s", d.differs, d.first)
	r.info(InfoValueULP, d.ulp)
	r.info(InfoValuePrecision, d.precision)
	if d.storeOnly+d.bridgeOnly+d.differs == 0 {
		bounds, values, ulp := compareChunks(rs.chunks, cs.chunks)
		r.mismatch(KindChunksBounds, key, bounds, "%d of %d chunks in range start/end elsewhere (bridge %d chunks)", bounds, len(rs.chunks), len(cs.chunks))
		r.mismatch(KindChunksDiffer, key, values, "%d of %d chunks have the same bounds but other samples outside the range", values, len(rs.chunks))
		r.info(InfoChunksULP, ulp)
	}
}

type sampleDiff struct {
	storeOnly, bridgeOnly, differs, ulp, precision int
	first                                          string // the first difference (not counting ULP ones)
}

// ulpDistance returns how many float64 values lie between a and b (MaxInt for
// different signs, NaNs or infinities).
func ulpDistance(a, b uint64) uint64 {
	fa, fb := math.Float64frombits(a), math.Float64frombits(b)
	if math.IsNaN(fa) || math.IsNaN(fb) || math.IsInf(fa, 0) || math.IsInf(fb, 0) || math.Signbit(fa) != math.Signbit(fb) {
		return math.MaxUint64
	}
	if a > b {
		return a - b
	}
	return b - a
}

// compareSamples walks two sorted sample lists.
func compareSamples(ref, cand []sample) (d sampleDiff) {
	note := func(format string, args ...any) {
		if d.first == "" {
			d.first = fmt.Sprintf(format, args...)
		}
	}
	i, j := 0, 0
	for i < len(ref) || j < len(cand) {
		switch {
		case j >= len(cand) || (i < len(ref) && ref[i].t < cand[j].t):
			note("t=%d only in the reference (%g)", ref[i].t, math.Float64frombits(ref[i].v))
			d.storeOnly++
			i++
		case i >= len(ref) || cand[j].t < ref[i].t:
			note("t=%d only in the bridge (%g)", cand[j].t, math.Float64frombits(cand[j].v))
			d.bridgeOnly++
			j++
		default:
			switch u := ulpDistance(ref[i].v, cand[j].v); {
			case ref[i].v == cand[j].v:
			case u <= maxULP:
				d.ulp++
			case withinPrecision(ref[i].v, cand[j].v):
				d.precision++
			default:
				note("t=%d reference %g (%#x), bridge %g (%#x)", ref[i].t, math.Float64frombits(ref[i].v), ref[i].v,
					math.Float64frombits(cand[j].v), cand[j].v)
				d.differs++
			}
			i++
			j++
		}
	}
	return d
}

// compareChunks compares the chunks overlapping the range of one series whose
// samples in the range are equal: chunks only one side has (cut differently),
// chunks with the same bounds but other samples outside the range, and chunks
// that differ only by ULP-rounded samples.
func compareChunks(ref, cand map[chunkRef]rawChunk) (bounds, values, ulp int) {
	type span struct{ minT, maxT int64 }
	cb := map[span]rawChunk{}
	for k, data := range cand {
		cb[span{k.minT, k.maxT}] = data
	}
	for k, data := range ref {
		if _, ok := cand[k]; ok {
			continue
		}
		other, ok := cb[span{k.minT, k.maxT}]
		if !ok {
			bounds++
			continue
		}
		a, b := decodeAll(data), decodeAll(other)
		if d := compareSamples(a, b); d.storeOnly+d.bridgeOnly+d.differs == 0 && a != nil && b != nil {
			ulp++
		} else {
			values++
		}
	}
	return
}

func decodeAll(c rawChunk) []sample {
	out, err := decodeSamples(c.enc, c.data)
	if err != nil {
		return nil
	}
	return out
}

// decodeSamples decodes a chunk. A native histogram sample is represented by
// a fingerprint of its whole content (equal histograms, equal values).
func decodeSamples(enc chunkenc.Encoding, data []byte) ([]sample, error) {
	chk, err := chunkenc.FromData(enc, data)
	if err != nil {
		return nil, err
	}
	var out []sample
	it := chk.Iterator(nil)
	for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
		switch vt {
		case chunkenc.ValFloat:
			t, v := it.At()
			out = append(out, sample{t, math.Float64bits(v)})
		case chunkenc.ValHistogram, chunkenc.ValFloatHistogram:
			t, fh := it.AtFloatHistogram(nil)
			out = append(out, sample{t, histogramFingerprint(fh)})
		}
	}
	return out, it.Err()
}

func histogramFingerprint(fh *histogram.FloatHistogram) uint64 {
	return xxhash.Sum64String(fmt.Sprintf("%d|%x|%x|%v|%s", fh.Schema, math.Float64bits(fh.ZeroThreshold), math.Float64bits(fh.Sum), fh.CustomValues, fh.String()))
}

// compareStrings compares label names or values: the bridge must return every
// value of the reference (VictoriaMetrics' index has day granularity, so it may
// return more), sorted and without duplicates.
func compareStrings(ref, cand []string, limit int) *Result {
	r := newResult()
	if !slices.IsSorted(cand) {
		r.mismatch(KindUnsorted, "", 1, "bridge values not sorted")
	}
	if n := len(cand) - len(slices.Compact(slices.Clone(cand))); n > 0 {
		r.mismatch(KindDuplicate, "", n, "bridge returned %d duplicate values", n)
	}
	if limit > 0 {
		if len(cand) > limit || len(cand) < min(limit, len(ref)) {
			r.mismatch(KindLimit, "", 1, "limit %d: bridge returned %d values, reference %d", limit, len(cand), len(ref))
		}
		r.Series = len(cand)
		return r
	}
	have := make(map[string]struct{}, len(cand))
	for _, v := range cand {
		have[v] = struct{}{}
	}
	in := make(map[string]struct{}, len(ref))
	for _, v := range ref {
		in[v] = struct{}{}
		if _, ok := have[v]; !ok {
			r.mismatch(KindMissingInBridge, "", 1, "%q only in the reference", v)
		}
	}
	for _, v := range cand {
		if _, ok := in[v]; !ok {
			r.info(InfoExtraLabels, 1)
		}
	}
	r.Series = len(ref)
	return r
}
