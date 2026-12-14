package nativehist

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/Droppers/vm-thanos-bridge/pkg/extsort"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// hiddenLabel tags the records of the component sort with the component
// (c, s, or b plus the vmrange). It sorts after every label name (0xff never
// occurs in UTF-8), so the components of one histogram are adjacent.
const hiddenLabel = "\xff"

const (
	compCount  = 'c'
	compSum    = 's'
	compBucket = 'b'
)

// maxExactInt is the largest integer every float64 below it represents exactly.
const maxExactInt = 1 << 53

// Stats counts what an Assembler built and skipped. A series counts once per
// window (block duration) it was built for.
type Stats struct {
	Series         int // native histogram series built, per window
	Samples        int // native histogram samples built
	SkippedSeries  int // per window: no buckets, mixed or unsupported layouts
	SkippedSamples int // incomplete or invalid samples (e.g. a missing _sum)
	Collisions     int // a plain series already has the histogram's labels
}

// Assembler collects the component series (_bucket with vmrange, _count,
// _sum) of histograms and rebuilds them as native histograms.
//
// Series are passed to Offer as they are exported (in any order, also in
// fragments); the components are encoded and sorted by histogram, with
// bounded memory like the export itself. Finish then builds each histogram
// window by window: every decision depends only on the samples of the window,
// so a block and a live export of the same window encode identical chunks.
type Assembler struct {
	layouts Layouts
	bases   map[string]struct{}
	window  int64
	sorter  *extsort.Sorter
	plain   map[uint64]struct{}
	parsed  map[string]bucket
	sb      labels.ScratchBuilder

	// Decoded samples of the current histogram's components.
	arenaT []int64
	arenaV []float64
	it     chunkenc.Iterator

	Stats Stats
}

// NewAssembler returns an Assembler for histograms named after bases (names
// without the _bucket suffix). Sorted runs spill to dir beyond bufBytes.
// windowMs is the block duration chunks are cut by (0 = no windows).
func NewAssembler(ctx context.Context, layouts Layouts, bases map[string]struct{}, dir string, bufBytes int, windowMs int64) *Assembler {
	s := extsort.NewWithContext(ctx, dir, bufBytes, false)
	s.ChunkWindow = windowMs
	return &Assembler{layouts: layouts, bases: bases, window: windowMs, sorter: s,
		plain: map[uint64]struct{}{}, parsed: map[string]bucket{}, sb: labels.NewScratchBuilder(16)}
}

// Close removes temporary files.
func (a *Assembler) Close() error { return a.sorter.Close() }

func splitName(name string) (base string, kind byte) {
	if b, ok := strings.CutSuffix(name, "_bucket"); ok {
		return b, compBucket
	}
	if b, ok := strings.CutSuffix(name, "_count"); ok {
		return b, compCount
	}
	if b, ok := strings.CutSuffix(name, "_sum"); ok {
		return b, compSum
	}
	return "", 0
}

// componentOf reports whether a series is a histogram component the
// Assembler would collect, and returns its histogram's labels.
func (a *Assembler) componentOf(lbls labels.Labels) (target labels.Labels, hidden string, ok bool) {
	base, kind := splitName(lbls.Get(labels.MetricName))
	if kind == 0 {
		return labels.EmptyLabels(), "", false
	}
	if _, ok := a.bases[base]; !ok {
		return labels.EmptyLabels(), "", false
	}
	vr := lbls.Get(LabelVMRange)
	switch {
	case kind == compBucket && vr == "": // a classic histogram (le) of the same name
		return labels.EmptyLabels(), "", false
	case kind != compBucket && vr != "":
		return labels.EmptyLabels(), "", false
	}
	hidden = string(kind) + vr
	a.sb.Reset()
	lbls.Range(func(l labels.Label) {
		switch l.Name {
		case labels.MetricName:
			a.sb.Add(l.Name, base)
		case LabelVMRange:
		default:
			a.sb.Add(l.Name, l.Value)
		}
	})
	a.sb.Add(hiddenLabel, hidden)
	return a.sb.Labels(), hidden, true
}

// Offer passes one exported series (or fragment). Components are kept, other
// series are ignored except for a plain series named like a histogram, whose
// labels are remembered: the histogram is not built over it.
func (a *Assembler) Offer(lbls labels.Labels, ts []int64, vs []float64) error {
	if len(ts) == 0 {
		return nil
	}
	if _, ok := a.bases[lbls.Get(labels.MetricName)]; ok {
		a.plain[lbls.Hash()] = struct{}{}
		return nil
	}
	key, _, ok := a.componentOf(lbls)
	if !ok {
		return nil
	}
	return a.sorter.Add(extsort.Record{Labels: key, Chunks: xorchunk.EncodeWindows(nil, ts, vs, xorchunk.MaxSamplesPerChunk, a.window)})
}

// Finish builds the histograms and calls emit for each, in no particular
// order, with its labels, chunks and number of samples. Can be called once.
func (a *Assembler) Finish(emit func(labels.Labels, []xorchunk.Chunk, int) error) error {
	var g group
	have := false
	flush := func() error {
		if !have {
			return nil
		}
		have = false
		return a.build(&g, emit)
	}
	err := a.sorter.Iterate(func(r extsort.Record) error {
		t, hidden := a.splitHidden(r.Labels)
		if have && !labels.Equal(t, g.target) {
			if err := flush(); err != nil {
				return err
			}
		}
		if !have {
			g.reset(t)
			a.arenaT, a.arenaV = a.arenaT[:0], a.arenaV[:0] // the previous histogram is built
			have = true
		}
		return g.add(a, hidden, r.Chunks)
	})
	if err != nil {
		return err
	}
	return flush()
}

func (a *Assembler) splitHidden(l labels.Labels) (labels.Labels, string) {
	a.sb.Reset()
	var hidden string
	l.Range(func(x labels.Label) {
		if x.Name == hiddenLabel {
			hidden = x.Value
			return
		}
		a.sb.Add(x.Name, x.Value)
	})
	return a.sb.Labels(), hidden
}

// decode decodes XOR chunks into the arena, which holds the samples of the
// current histogram's components (reset per histogram).
func (a *Assembler) decode(chks []xorchunk.Chunk) ([]int64, []float64, error) {
	n := 0
	for _, c := range chks {
		if len(c.Data) >= 2 {
			n += int(binary.BigEndian.Uint16(c.Data)) // XOR chunks start with their sample count
		}
	}
	start := len(a.arenaT)
	if cap(a.arenaT)-start < n {
		// Earlier components keep the old arrays; nothing writes to them again.
		size := max(2*cap(a.arenaT), start+n, 4096)
		a.arenaT = append(make([]int64, 0, size), a.arenaT...)
		a.arenaV = append(make([]float64, 0, size), a.arenaV...)
	}
	for _, c := range chks {
		ch, err := chunkenc.FromData(chunkenc.EncXOR, c.Data)
		if err != nil {
			return nil, nil, err
		}
		a.it = ch.Iterator(a.it)
		for a.it.Next() == chunkenc.ValFloat {
			t, v := a.it.At()
			a.arenaT = append(a.arenaT, t)
			a.arenaV = append(a.arenaV, v)
		}
		if err := a.it.Err(); err != nil {
			return nil, nil, err
		}
	}
	end := len(a.arenaT)
	return a.arenaT[start:end:end], a.arenaV[start:end:end], nil
}

func (a *Assembler) parse(vmrange string) bucket {
	b, ok := a.parsed[vmrange]
	if !ok {
		b = parseVMRange(vmrange, a.layouts)
		a.parsed[vmrange] = b
	}
	return b
}

// component is the decoded samples of one component series.
type component struct {
	b   bucket
	ts  []int64
	vs  []float64
	pos int // read position
}

// seek advances to the first sample at or after t.
func (c *component) seek(t int64) {
	for c.pos < len(c.ts) && c.ts[c.pos] < t {
		c.pos++
	}
}

// at returns the value at exactly t (after seek(t)).
func (c *component) at(t int64) (float64, bool) {
	if c.pos < len(c.ts) && c.ts[c.pos] == t {
		return c.vs[c.pos], true
	}
	return 0, false
}

// inWindow reports whether a sample is left before end (after seeking).
func (c *component) inWindow(end int64) bool { return c.pos < len(c.ts) && c.ts[c.pos] < end }

type group struct {
	target     labels.Labels
	count, sum *component
	buckets    []*component // exponential (sorted by neg, schema, index) or custom (by index)
	zeros      []*component
	other      int // buckets with an unsupported layout
}

func (g *group) reset(t labels.Labels) {
	*g = group{target: t, buckets: g.buckets[:0], zeros: g.zeros[:0]}
}

func (g *group) add(a *Assembler, hidden string, chks []xorchunk.Chunk) error {
	c := &component{}
	var err error
	if c.ts, c.vs, err = a.decode(chks); err != nil {
		return err
	}
	switch hidden[0] {
	case compCount:
		g.count = c
	case compSum:
		g.sum = c
	default:
		c.b = a.parse(hidden[1:])
		switch c.b.kind {
		case kindZero:
			g.zeros = append(g.zeros, c)
		case kindUnsupported:
			g.other++
			g.buckets = append(g.buckets, c)
		default:
			g.buckets = append(g.buckets, c)
		}
	}
	return nil
}

func floorTo(t, step int64) int64 {
	q := t / step
	if t%step != 0 && t < 0 {
		q--
	}
	return q * step
}

func (a *Assembler) build(g *group, emit func(labels.Labels, []xorchunk.Chunk, int) error) error {
	if g.count == nil || len(g.buckets)+len(g.zeros) == 0 {
		a.Stats.SkippedSeries++ // e.g. the _count/_sum of a classic histogram
		return nil
	}
	if _, ok := a.plain[g.target.Hash()]; ok {
		a.Stats.Collisions++
		return nil
	}
	slices.SortFunc(g.buckets, func(x, y *component) int {
		return cmp.Or(cmp.Compare(x.b.kind, y.b.kind), boolCmp(x.b.neg, y.b.neg), cmp.Compare(x.b.schema, y.b.schema), cmp.Compare(x.b.index, y.b.index))
	})
	b := builder{g: g}
	var out []xorchunk.Chunk
	samples := 0
	ts, vs := g.count.ts, g.count.vs
	for i := 0; i < len(ts); {
		end := int64(math.MaxInt64)
		if a.window > 0 {
			end = floorTo(ts[i], a.window) + a.window
		}
		j := i + 1
		for j < len(ts) && ts[j] < end {
			j++
		}
		var n int
		out, n = b.window(a, ts[i:j], vs[i:j], end, out)
		samples += n
		i = j
	}
	if samples == 0 {
		return nil
	}
	return emit(g.target, out, samples)
}

func boolCmp(x, y bool) int {
	switch {
	case x == y:
		return 0
	case !x:
		return -1
	}
	return 1
}

// builder builds the samples of one histogram, reusing its buffers.
type builder struct {
	g       *group
	zt      []float64 // inferred zero threshold per sample of the window, -1 if unknown
	seen    []float64
	before  []float64
	h       histogram.Histogram
	fh      histogram.FloatHistogram
	pIdx    []int32
	pVal    []float64
	nIdx    []int32
	nVal    []float64
	present []*component
}

func isInt(v float64) bool { return v >= 0 && v < maxExactInt && v == math.Trunc(v) }

// window builds the histogram samples at the _count timestamps cts (all in
// one window ending before end) and appends their chunks to out.
func (b *builder) window(a *Assembler, cts []int64, cvs []float64, end int64, out []xorchunk.Chunk) ([]xorchunk.Chunk, int) {
	g := b.g
	start := cts[0]
	// Which layouts have buckets in this window?
	var exp, custom, other bool
	b.present = b.present[:0]
	for _, c := range g.buckets {
		c.seek(start)
		if !c.inWindow(end) {
			continue
		}
		b.present = append(b.present, c)
		switch c.b.kind {
		case kindExp:
			exp = true
		case kindCustom:
			custom = true
		default:
			other = true
		}
	}
	for _, c := range g.zeros {
		c.seek(start)
		if c.inWindow(end) {
			exp = true
		}
	}
	if other || exp == custom {
		// Unsupported or mixed layouts, or no buckets at all in this window.
		a.Stats.SkippedSeries++
		return out, 0
	}
	if !custom {
		b.inferZeroThresholds(cts, cvs, end)
	}
	// Integer histograms (smaller chunks) unless a count isn't a whole number.
	ints := true
	for _, v := range cvs {
		if !value.IsStaleNaN(v) && !isInt(v) {
			ints = false
			break
		}
	}
	for _, c := range append(b.present, g.zeros...) {
		for k := c.pos; ints && k < len(c.ts) && c.ts[k] < end; k++ {
			if v := c.vs[k]; !value.IsStaleNaN(v) && !isInt(v) {
				ints = false
			}
		}
	}
	schema := int32(math.MinInt32) // of the previous sample, for samples without buckets
	for _, c := range b.present {
		if c.b.kind == kindExp && c.b.schema > schema {
			schema = c.b.schema
		}
	}
	if custom {
		schema = histogram.CustomBucketsSchema
	} else if schema == math.MinInt32 {
		schema = 0 // only a zero bucket
	}

	// OpenTelemetry histograms have no sum when negative values were recorded:
	// then VictoriaMetrics has no _sum, and the sum is unknown (NaN). If the
	// window has a _sum, every sample needs one.
	hasSum := false
	if g.sum != nil {
		g.sum.seek(start)
		hasSum = g.sum.inWindow(end)
	}

	w := chunkWriter{float: !ints, max: xorchunk.MaxSamplesPerChunk}
	if custom {
		w.max = maxCustomBucketSamplesPerChunk
	}
	n := 0
	for k, t := range cts {
		sv := math.NaN()
		if hasSum {
			g.sum.seek(t)
			var ok bool
			if sv, ok = g.sum.at(t); !ok {
				a.Stats.SkippedSamples++
				continue
			}
		}
		cv := cvs[k]
		if value.IsStaleNaN(cv) || value.IsStaleNaN(sv) {
			if w.add(t, staleH(), staleFH()) == nil {
				n++
			}
			continue
		}
		s, ok := b.sample(k, t, cv, sv, schema, custom)
		if !ok || (ints && !countsAddUp(&b.h)) {
			a.Stats.SkippedSamples++
			continue
		}
		schema = s
		if err := w.add(t, &b.h, &b.fh); err != nil {
			a.Stats.SkippedSamples++
			continue
		}
		n++
	}
	if n > 0 {
		a.Stats.Series++
		a.Stats.Samples += n
	}
	return w.finish(out), n
}

var staleNaN = math.Float64frombits(value.StaleNaN)

func staleH() *histogram.Histogram       { return &histogram.Histogram{Sum: staleNaN} }
func staleFH() *histogram.FloatHistogram { return &histogram.FloatHistogram{Sum: staleNaN} }
func spansAppend(spans []histogram.Span, idx []int32) []histogram.Span {
	for k, i := range idx {
		switch {
		case k == 0:
			spans = append(spans, histogram.Span{Offset: i, Length: 1})
		case i == idx[k-1]+1:
			spans[len(spans)-1].Length++
		default:
			spans = append(spans, histogram.Span{Offset: i - idx[k-1] - 1, Length: 1})
		}
	}
	return spans
}

// inferZeroThresholds sets b.zt[k], the zero threshold for the k-th sample of
// the window if it has no zero bucket. VictoriaMetrics doesn't keep the
// threshold of an empty zero bucket, so it is taken from the samples around:
// the last zero bucket before in the same counter reset segment (zero counts
// only grow between resets), else the next one in that segment, else the
// last one before the reset (a restarted producer has the same settings),
// else -1 (unknown). Thresholds then only decrease where the counter resets,
// which is what PromQL and Thanos' downsampling read a decrease as.
func (b *builder) inferZeroThresholds(cts []int64, cvs []float64, end int64) {
	n := len(cts)
	b.zt = slices.Grow(b.zt[:0], n)[:n]
	seen := slices.Grow(b.seen[:0], n)[:n] // threshold of the zero bucket at k, -1 if none
	b.seen = seen
	for k := range seen {
		seen[k] = -1
	}
	for _, c := range b.g.zeros {
		k := 0
		for i := c.pos; i < len(c.ts) && c.ts[i] < end; i++ {
			for k < n && cts[k] < c.ts[i] {
				k++
			}
			if k < n && cts[k] == c.ts[i] && c.vs[i] > 0 {
				seen[k] = max(seen[k], c.b.threshold)
			}
		}
	}
	before := slices.Grow(b.before[:0], n)[:n] // last threshold before k in earlier segments
	b.before = before
	segment := func(k int) bool { return k > 0 && cvs[k] < cvs[k-1] } // a reset starts a new segment
	last, lastAny := -1.0, -1.0
	for k := range n {
		if segment(k) {
			last = -1
		}
		before[k] = lastAny
		if seen[k] >= 0 {
			last, lastAny = seen[k], seen[k]
		}
		b.zt[k] = last
	}
	next := -1.0
	for k := n - 1; k >= 0; k-- {
		if seen[k] >= 0 {
			next = seen[k]
		}
		if b.zt[k] < 0 {
			b.zt[k] = next
			if next < 0 {
				b.zt[k] = before[k] // -1 if none
			}
		}
		if segment(k) {
			next = -1
		}
	}
}

// sample fills b.h and b.fh with the k-th histogram of the window, at t.
// defSchema is used when no exponential bucket has a sample at t. It returns
// the sample's schema.
func (b *builder) sample(k int, t int64, count, sum float64, defSchema int32, custom bool) (int32, bool) {
	if math.IsNaN(count) || count < 0 {
		return 0, false
	}
	g := b.g
	b.pIdx, b.pVal, b.nIdx, b.nVal = b.pIdx[:0], b.pVal[:0], b.nIdx[:0], b.nVal[:0]
	schema, schemaSet := defSchema, false
	for _, c := range b.present {
		c.seek(t)
		v, ok := c.at(t)
		if !ok {
			continue
		}
		if math.IsNaN(v) || v < 0 {
			return 0, false // includes a staleness marker without one on _count
		}
		if v == 0 {
			continue
		}
		if !custom {
			if schemaSet && c.b.schema != schema {
				return 0, false // buckets of two schemas at once
			}
			schema, schemaSet = c.b.schema, true
		}
		if c.b.neg {
			b.nIdx, b.nVal = append(b.nIdx, c.b.index), append(b.nVal, v)
		} else {
			b.pIdx, b.pVal = append(b.pIdx, c.b.index), append(b.pVal, v)
		}
	}
	zc, zt, zeros := 0.0, 0.0, 0
	for _, c := range g.zeros {
		c.seek(t)
		if v, ok := c.at(t); ok {
			if math.IsNaN(v) || v < 0 {
				return 0, false
			}
			zc, zt = v, c.b.threshold
			zeros++
		}
	}
	switch {
	case zeros > 1:
		return 0, false // zero buckets with two thresholds at once
	case zeros == 0 && !custom:
		// The threshold of an empty zero bucket is inferred (see
		// inferZeroThresholds), else Prometheus' default. A threshold may cut
		// into a bucket, but no populated bucket can lie entirely within it.
		zt = defaultZeroThreshold
		if b.zt[k] >= 0 {
			zt = b.zt[k]
		}
		if low := b.lowestUpper(schema); zt >= low {
			zt = 0
			if defaultZeroThreshold < low {
				zt = defaultZeroThreshold
			}
		}
	}

	// Both forms share the spans; the integer form stores bucket deltas.
	h, fh := &b.h, &b.fh
	pSpans := spansAppend(h.PositiveSpans[:0], b.pIdx)
	nSpans := spansAppend(h.NegativeSpans[:0], b.nIdx)
	*h = histogram.Histogram{Schema: schema, Count: uint64(count), Sum: sum, ZeroThreshold: zt, ZeroCount: uint64(zc),
		PositiveSpans: pSpans, NegativeSpans: nSpans,
		PositiveBuckets: deltas(h.PositiveBuckets[:0], b.pVal), NegativeBuckets: deltas(h.NegativeBuckets[:0], b.nVal)}
	*fh = histogram.FloatHistogram{Schema: schema, Count: count, Sum: sum, ZeroThreshold: zt, ZeroCount: zc,
		PositiveSpans: pSpans, NegativeSpans: nSpans,
		PositiveBuckets: append(fh.PositiveBuckets[:0], b.pVal...), NegativeBuckets: append(fh.NegativeBuckets[:0], b.nVal...)}
	if custom {
		h.CustomValues, fh.CustomValues = vmCustomValues, vmCustomValues
	}
	return schema, true
}

// lowestUpper is the smallest outer bound (in magnitude) of the sample's
// populated buckets (+Inf if none): a zero threshold at or above it would
// contain a whole populated bucket.
func (b *builder) lowestUpper(schema int32) float64 {
	low := math.Inf(1)
	for _, idx := range [][]int32{b.pIdx, b.nIdx} {
		if len(idx) > 0 {
			// Indexes are sorted; bucket i spans (base^(i-1), base^i] in magnitude.
			low = min(low, math.Exp2(float64(idx[0])/math.Ldexp(1, int(schema))))
		}
	}
	return low
}

// countsAddUp is the data-dependent part of histogram.Histogram.Validate
// (the rest holds by construction: sorted spans, non-negative counts, valid
// schema and custom bounds): the buckets must add up to the count, or to at
// most the count if the sum is NaN (NaN observations are in no bucket). A
// _count scraped apart from its buckets would fail this.
func countsAddUp(h *histogram.Histogram) bool {
	total := h.ZeroCount
	for _, bs := range [][]int64{h.PositiveBuckets, h.NegativeBuckets} {
		c := int64(0)
		for _, d := range bs {
			c += d
			total += uint64(c)
		}
	}
	if math.IsNaN(h.Sum) {
		return total <= h.Count
	}
	return total == h.Count
}

func deltas(dst []int64, vs []float64) []int64 {
	prev := int64(0)
	for _, v := range vs {
		c := int64(v)
		dst = append(dst, c-prev)
		prev = c
	}
	return dst
}

// maxCustomBucketSamplesPerChunk caps chunks of native histograms with the
// VictoriaMetrics layout. Every chunk repeats the 487 custom bounds (about
// 3.5 KiB), so these chunks take a whole 2h window at a 15s interval.
const maxCustomBucketSamplesPerChunk = 480

// chunkWriter encodes histogram samples of one window into chunks of at most
// max samples. The appender also cuts a new chunk on counter resets and layout
// changes it can't recode.
type chunkWriter struct {
	float bool
	max   int
	out   []xorchunk.Chunk
	chk   chunkenc.Chunk
	app   chunkenc.Appender
	mint  int64
	last  int64
}

func (w *chunkWriter) add(t int64, h *histogram.Histogram, fh *histogram.FloatHistogram) error {
	var prev chunkenc.Appender
	if w.chk != nil && w.chk.NumSamples() >= w.max {
		prev = w.app // the next chunk's counter reset header is relative to it
		w.close()
	}
	if w.chk == nil {
		if w.float {
			w.chk = chunkenc.NewFloatHistogramChunk()
		} else {
			w.chk = chunkenc.NewHistogramChunk()
		}
		app, err := w.chk.Appender()
		if err != nil {
			return err
		}
		w.app, w.mint = app, t
	}
	var (
		nc      chunkenc.Chunk
		recoded bool
		app     chunkenc.Appender
		err     error
	)
	if w.float {
		nc, recoded, app, err = w.app.AppendFloatHistogram(prev, 0, t, fh, false)
	} else {
		nc, recoded, app, err = w.app.AppendHistogram(prev, 0, t, h, false)
	}
	if err != nil {
		return err
	}
	if nc != nil {
		if !recoded {
			w.close() // the current chunk is complete, the sample starts a new one
			w.mint = t
		}
		w.chk = nc
	}
	w.app, w.last = app, t
	return nil
}

func (w *chunkWriter) close() {
	if w.chk != nil && w.chk.NumSamples() > 0 {
		w.out = append(w.out, xorchunk.Chunk{MinTime: w.mint, MaxTime: w.last, Data: bytes.Clone(w.chk.Bytes()), Enc: w.chk.Encoding()})
	}
	w.chk = nil
}

func (w *chunkWriter) finish(out []xorchunk.Chunk) []xorchunk.Chunk {
	w.close()
	return append(out, w.out...)
}
