// Package store implements the Thanos StoreAPI and InfoAPI on top of VictoriaMetrics,
// like the Thanos sidecar does for Prometheus.
//
// It only depends on the StoreAPI wire contract (protobuf generated from Thanos'
// .proto files into pkg/thanospb), not on Thanos' Go packages.
package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Droppers/vm-thanos-bridge/pkg/extsort"
	"github.com/Droppers/vm-thanos-bridge/pkg/shard"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// Options configures the store.
type Options struct {
	ExternalLabels labels.Labels
	// Retention is how far back VictoriaMetrics has data; never serve older.
	Retention time.Duration
	// Window is how far back the StoreAPI serves when everything older is
	// already in the bucket (like the sidecar only serving Prometheus' short
	// local retention). 0 means: always serve the full Retention.
	Window time.Duration
	// OldestUnshipped returns the start (ms) of the oldest window whose data is
	// not yet reliably queryable from the bucket. The StoreAPI always serves from
	// there, so a stalled shipper never makes data invisible. May be nil.
	OldestUnshipped func() int64
	// MaxSamplesPerRequest bounds the work of a single Series() call (0 = unlimited).
	MaxSamplesPerRequest int64
	// MaxConcurrentSeries bounds concurrent Series() exports from VictoriaMetrics
	// (protects vmsingle's memory from concurrent broad queries). 0 = 4.
	MaxConcurrentSeries int
	// ChunkWindow (ms) is the block duration of the shipper: chunks are cut per
	// epoch-aligned window exactly like the uploaded blocks, so data served from
	// both the bridge and the bucket (hand-off) is byte-identical and Thanos drops
	// the duplicates. 0 = no windows.
	ChunkWindow int64
	// InBucket reports whether the window starting at the given time (ms) is in
	// the bucket. For such windows the export is extended to the whole window so
	// that the chunks match the block's. May be nil.
	InBucket func(windowStart int64) bool
	// CoalesceWait is how long the first shard of a vertically sharded query
	// waits for its sibling shards before exporting (the export starts as soon
	// as all shards arrived). 0 = 100ms.
	CoalesceWait time.Duration
	// TmpDir receives sorted spill runs for large Series() results (results must be
	// streamed sorted by labels; VictoriaMetrics returns them unsorted).
	TmpDir string
	// SortBufferBytes is the in-memory budget per Series() call before spilling.
	SortBufferBytes int
	// ExportFormat for Series() (default native). The native export sends
	// VictoriaMetrics' storage blocks as stored: no JSON formatting on its side,
	// no text parsing on ours. If it can't be decoded (or the endpoint is
	// missing), the JSON export is used from then on.
	ExportFormat vm.ExportFormat
	// CoalesceSamples bounds the samples kept per Series() call to join a
	// series' fragments before encoding (native exports; 0 = 256Ki, about
	// 4 MiB; negative = off: fragments are merged by the sort instead).
	CoalesceSamples int
	// ExportReduceMem forces reduce_mem_usage exports for every JSON Series()
	// call. By default only broad selectors (no exact __name__) use it: it keeps
	// VM's memory flat, but live data then arrives in ~6x more fragments.
	ExportReduceMem bool
}

// DefaultStoreCoalesceSamples is the default of Options.CoalesceSamples.
const DefaultStoreCoalesceSamples = 256 << 10

// Store serves recent data from VictoriaMetrics over the Thanos StoreAPI.
type Store struct {
	thanospb.UnimplementedStoreServer
	thanospb.UnimplementedInfoServer

	vm     *vm.Client
	opts   Options
	logger log.Logger
	sem    chan struct{}

	requests  *prometheus.CounterVec
	series    prometheus.Histogram
	samples   prometheus.Histogram
	duration  *prometheus.HistogramVec
	spills    prometheus.Counter
	fragments prometheus.Counter
	waiting   prometheus.Gauge
	exports   prometheus.Counter
	coalesced prometheus.Counter

	nativeFailed    atomic.Bool // a native export could not be decoded; JSON is used since
	nativeFallbacks prometheus.Counter

	gmu    sync.Mutex
	groups map[exportKey]*exportGroup
}

var reqSeq atomic.Uint64

// New creates a Store.
func New(c *vm.Client, opts Options, logger log.Logger, reg prometheus.Registerer) *Store {
	if opts.TmpDir == "" {
		opts.TmpDir = filepath.Join(os.TempDir(), "vmbridge-store")
	}
	if opts.MaxConcurrentSeries <= 0 {
		opts.MaxConcurrentSeries = 4
	}
	if opts.CoalesceWait <= 0 {
		opts.CoalesceWait = 100 * time.Millisecond
	}
	_ = os.RemoveAll(opts.TmpDir) // leftovers of requests interrupted by a restart
	f := promauto.With(reg)
	return &Store{
		vm:     c,
		opts:   opts,
		logger: logger,
		sem:    make(chan struct{}, opts.MaxConcurrentSeries),
		requests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_store_requests_total", Help: "StoreAPI requests by method and result.",
		}, []string{"method", "result"}),
		series: f.NewHistogram(prometheus.HistogramOpts{
			Name: "vmbridge_store_series_per_request", Help: "Series returned per Series() call.",
			Buckets: prometheus.ExponentialBuckets(1, 4, 12),
		}),
		samples: f.NewHistogram(prometheus.HistogramOpts{
			Name: "vmbridge_store_samples_per_request", Help: "Samples read per Series() call.",
			Buckets: prometheus.ExponentialBuckets(100, 4, 12),
		}),
		duration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vmbridge_store_request_duration_seconds", Help: "StoreAPI request duration.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2.5, 12),
		}, []string{"method"}),
		spills: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_store_sort_spill_runs_total", Help: "Sorted runs spilled to disk by Series() calls.",
		}),
		fragments: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_store_merged_fragments_total", Help: "Series fragments (reduce_mem_usage exports) merged by Series() calls.",
		}),
		waiting: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_store_series_waiting", Help: "Exports waiting for an export slot.",
		}),
		exports: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_store_exports_total", Help: "VictoriaMetrics exports (or series lookups) run for Series() calls.",
		}),
		coalesced: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_store_coalesced_requests_total", Help: "Series() calls served by the export of a sibling shard request.",
		}),
		nativeFallbacks: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_store_native_export_fallbacks_total",
			Help: "Series() exports switched to JSON because the native export could not be decoded (JSON is used from then on).",
		}),
		groups: map[exportKey]*exportGroup{},
	}
}

func (s *Store) timestamps() (int64, int64) {
	now := time.Now()
	floor := now.Add(-s.opts.Retention).UnixMilli()
	mint := floor
	if s.opts.Window > 0 {
		mint = now.Add(-s.opts.Window).UnixMilli()
		if s.opts.OldestUnshipped != nil {
			mint = min(mint, s.opts.OldestUnshipped())
		}
		mint = max(mint, floor)
	}
	return mint, int64(^uint64(0) >> 1) // math.MaxInt64
}

func toLabelPB(l labels.Labels) []*labelpb.Label {
	out := make([]*labelpb.Label, 0, l.Len())
	l.Range(func(x labels.Label) { out = append(out, &labelpb.Label{Name: x.Name, Value: x.Value}) })
	return out
}

func (s *Store) labelSets() []*labelpb.ZLabelSet {
	if s.opts.ExternalLabels.IsEmpty() {
		return nil
	}
	return []*labelpb.ZLabelSet{{Labels: toLabelPB(s.opts.ExternalLabels)}}
}

// Info implements the InfoAPI. Thanos Query uses it to discover the endpoint.
// Sharding is advertised and applied server-side (see package shard for why
// leaving it to Thanos Query is not safe with batched responses).
func (s *Store) Info(_ context.Context, _ *thanospb.InfoRequest) (*thanospb.InfoResponse, error) {
	mint, maxt := s.timestamps()
	ls := s.labelSets()
	var tsdbInfos []*thanospb.TSDBInfo
	if len(ls) > 0 {
		tsdbInfos = []*thanospb.TSDBInfo{{Labels: ls[0], MinTime: mint, MaxTime: maxt}}
	}
	return &thanospb.InfoResponse{
		LabelSets:     ls,
		ComponentType: "sidecar",
		Store: &thanospb.StoreInfo{
			MinTime:                      mint,
			MaxTime:                      maxt,
			SupportsSharding:             true,
			SupportsWithoutReplicaLabels: true,
			TsdbInfos:                    tsdbInfos,
		},
	}, nil
}

func toPromMatchers(ms []*thanospb.LabelMatcher) ([]*labels.Matcher, error) {
	out := make([]*labels.Matcher, 0, len(ms))
	for _, m := range ms {
		var t labels.MatchType
		switch m.GetType() {
		case thanospb.LabelMatcher_EQ:
			t = labels.MatchEqual
		case thanospb.LabelMatcher_NEQ:
			t = labels.MatchNotEqual
		case thanospb.LabelMatcher_RE:
			t = labels.MatchRegexp
		case thanospb.LabelMatcher_NRE:
			t = labels.MatchNotRegexp
		default:
			return nil, fmt.Errorf("unknown matcher type %v", m.GetType())
		}
		pm, err := labels.NewMatcher(t, m.GetName(), m.GetValue())
		if err != nil {
			return nil, err
		}
		out = append(out, pm)
	}
	return out, nil
}

// matchesExternalLabels checks matchers against external labels. It returns
// false if an external-label matcher can't match, and otherwise the remaining
// matchers that must be evaluated by VictoriaMetrics.
func matchesExternalLabels(ms []*thanospb.LabelMatcher, ext labels.Labels) (bool, []*labels.Matcher, error) {
	pms, err := toPromMatchers(ms)
	if err != nil {
		return false, nil, err
	}
	var rest []*labels.Matcher
	for _, m := range pms {
		v := ext.Get(m.Name)
		if v == "" {
			rest = append(rest, m)
			continue
		}
		if !m.Matches(v) {
			return false, nil, nil
		}
	}
	return true, rest, nil
}

// withExternal adds external labels (they take precedence, like in the sidecar)
// and removes the labels Thanos asked to drop (WithoutReplicaLabels).
func withExternal(lset, ext labels.Labels, without []string) labels.Labels {
	b := labels.NewBuilder(lset)
	ext.Range(func(l labels.Label) { b.Set(l.Name, l.Value) })
	for _, n := range without {
		b.Del(n)
	}
	return b.Labels()
}

func hasExactName(ms []*labels.Matcher) bool {
	for _, m := range ms {
		if m.Name == labels.MetricName && m.Type == labels.MatchEqual && m.Value != "" {
			return true
		}
	}
	return false
}

// Series implements StoreServer. Results go through an external sort (bounded
// memory, spills to TmpDir) and are streamed in label order.
//
// The shards of a vertically sharded query (Thanos Query Frontend sends them at
// the same time) share one VictoriaMetrics export: without that, every shard
// would export all matching series and discard the others' share.
func (s *Store) Series(r *thanospb.SeriesRequest, srv thanospb.Store_SeriesServer) (err error) {
	start := time.Now()
	defer func() { s.observe("series", start, err) }()
	ctx := srv.Context()

	match, matchers, err := matchesExternalLabels(r.GetMatchers(), s.opts.ExternalLabels)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if !match {
		return nil
	}
	if len(matchers) == 0 {
		return status.Error(codes.InvalidArgument, "no matchers specified (excluding external labels)")
	}
	if availableMin, _ := s.timestamps(); max(r.GetMinTime(), availableMin) > r.GetMaxTime() {
		return nil
	}
	selector := vm.Selector(matchers)

	dir := filepath.Join(s.opts.TmpDir, fmt.Sprintf("series-%d-%d", time.Now().UnixNano(), reqSeq.Add(1)))
	sorter := extsort.New(dir, s.opts.SortBufferBytes, false)
	sorter.ChunkWindow = s.opts.ChunkWindow
	defer sorter.Close()

	// Vertical sharding: hash the labels as sent (external labels added,
	// replica labels removed), like Thanos' proxy would.
	si := r.GetShardInfo()
	k := &sink{sorter: sorter, maxSamples: s.opts.MaxSamplesPerRequest}
	if si != nil {
		k.shard = shard.New(si.GetBy(), si.GetLabels(), si.GetTotalShards(), si.GetShardIndex())
	}
	g, leader := s.join(r, selector, k, si != nil && si.GetTotalShards() > 1)
	if leader {
		go s.runGroup(g, r, selector, matchers)
	}
	select {
	case <-g.done:
	case <-ctx.Done():
		k.leave() // the exporter stops writing to our sorter before Close
		return status.FromContextError(ctx.Err()).Err()
	}
	k.mu.Lock()
	kerr, samples := k.err, k.samples
	k.mu.Unlock()
	if kerr != nil {
		return kerr
	}
	if g.err != nil {
		return g.err
	}
	if !r.GetSkipChunks() {
		s.samples.Observe(float64(samples))
	}

	// ProxyStore merges per-store streams and requires them to be sorted.
	batchSize := int(r.GetResponseBatchSize())
	limit := int(r.GetLimit())
	var batch []*thanospb.Series
	flush := func() error {
		defer func() { batch = batch[:0] }()
		if len(batch) == 0 {
			return nil
		}
		if batchSize <= 1 {
			for _, ser := range batch {
				if err := srv.Send(&thanospb.SeriesResponse{Result: &thanospb.SeriesResponse_Series{Series: ser}}); err != nil {
					return err
				}
			}
			return nil
		}
		return srv.Send(&thanospb.SeriesResponse{Result: &thanospb.SeriesResponse_Batch{Batch: &thanospb.SeriesBatch{Series: slices.Clone(batch)}}})
	}
	sent := 0
	errLimit := fmt.Errorf("limit reached")
	err = sorter.Iterate(func(rec extsort.Record) error {
		chks := rec.Chunks
		if !r.GetSkipChunks() {
			// Like Store Gateway: only chunks overlapping the requested range, and no
			// series without any (the export may cover whole windows, see
			// alignToBucketWindows). Also makes Limit count the same series.
			if chks = overlapping(chks, r.GetMinTime(), r.GetMaxTime()); len(chks) == 0 {
				return nil
			}
		}
		if limit > 0 && sent >= limit {
			return errLimit
		}
		aggr := make([]*thanospb.AggrChunk, len(chks))
		for i, c := range chks {
			aggr[i] = &thanospb.AggrChunk{MinTime: c.MinTime, MaxTime: c.MaxTime,
				Raw: &thanospb.Chunk{Type: thanospb.Chunk_XOR, Data: c.Data, Hash: xxhash.Sum64(c.Data)}}
		}
		batch = append(batch, &thanospb.Series{Labels: toLabelPB(rec.Labels), Chunks: aggr})
		sent++
		if len(batch) >= max(batchSize, 1) {
			return flush()
		}
		return nil
	})
	if err != nil && err != errLimit {
		return status.Error(codes.Internal, err.Error())
	}
	if err := flush(); err != nil {
		return err
	}
	s.series.Observe(float64(sent))
	s.spills.Add(float64(sorter.Runs()))
	s.fragments.Add(float64(sorter.Fragments))
	return nil
}

// overlapping returns the chunks that overlap [mint, maxt] (chunks are sorted
// by time and don't overlap each other).
func overlapping(chks []xorchunk.Chunk, mint, maxt int64) []xorchunk.Chunk {
	i := 0
	for i < len(chks) && chks[i].MaxTime < mint {
		i++
	}
	j := len(chks)
	for j > i && chks[j-1].MinTime > maxt {
		j--
	}
	return chks[i:j]
}

// exportKey identifies Series() calls that can share one export: the shards of
// one vertically sharded query.
type exportKey struct {
	selector    string
	minT, maxT  int64 // as requested, before clamping to what is available
	skipChunks  bool
	without     string
	by          bool
	shardLabels string
	totalShards int64
}

// sink receives the series of one Series() call.
type sink struct {
	shard      *shard.Matcher // nil = all series
	sorter     *extsort.Sorter
	maxSamples int64
	group      *exportGroup

	mu      sync.Mutex
	gone    bool  // the request went away
	err     error // request-specific failure, e.g. the sample limit
	samples int64
}

// add is called by the exporting goroutine only.
func (k *sink) add(rec extsort.Record, samples int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.gone || k.err != nil {
		return
	}
	k.samples += int64(samples)
	if k.maxSamples > 0 && k.samples > k.maxSamples {
		k.failLocked(status.Errorf(codes.ResourceExhausted, "query would return more than %d samples", k.maxSamples))
		return
	}
	if err := k.sorter.Add(rec); err != nil {
		k.failLocked(status.Error(codes.Internal, err.Error()))
	}
}

func (k *sink) failLocked(err error) {
	k.err = err
	k.group.release()
}

// leave is called by the request goroutine when it gives up. Afterwards the
// exporter no longer touches the sink's sorter.
func (k *sink) leave() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.gone && k.err == nil {
		k.group.release()
	}
	k.gone = true
}

// exportGroup is one VictoriaMetrics export feeding one or more sinks.
type exportGroup struct {
	key      exportKey
	expected int // sinks to wait for before starting
	sinks    []*sink
	full     chan struct{}
	started  bool
	done     chan struct{} // closed after err is set
	err      error
	ctx      context.Context // cancelled when no sink is interested anymore
	cancel   context.CancelFunc
	active   atomic.Int32
}

func (g *exportGroup) release() {
	if g.active.Add(-1) == 0 {
		g.cancel()
	}
}

// join adds k to a pending group for the same query, or creates a new group
// (leader == true: the caller must start runGroup).
func (s *Store) join(r *thanospb.SeriesRequest, selector string, k *sink, shareable bool) (g *exportGroup, leader bool) {
	key := exportKey{selector: selector, minT: r.GetMinTime(), maxT: r.GetMaxTime(), skipChunks: r.GetSkipChunks(),
		without: strings.Join(r.GetWithoutReplicaLabels(), "\xff")}
	expected := 1
	if si := r.GetShardInfo(); shareable && si != nil {
		key.by, key.shardLabels, key.totalShards = si.GetBy(), strings.Join(si.GetLabels(), "\xff"), si.GetTotalShards()
		expected = int(si.GetTotalShards())
	}
	s.gmu.Lock()
	defer s.gmu.Unlock()
	if shareable {
		if g := s.groups[key]; g != nil && !g.started && g.ctx.Err() == nil {
			g.sinks = append(g.sinks, k)
			k.group = g
			g.active.Add(1)
			if len(g.sinks) == g.expected {
				close(g.full)
			}
			return g, false
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	g = &exportGroup{key: key, expected: expected, sinks: []*sink{k}, full: make(chan struct{}), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	g.active.Store(1)
	k.group = g
	if expected <= 1 {
		close(g.full)
	} else {
		s.groups[key] = g
	}
	return g, true
}

// runGroup waits for the sibling shards, then runs one export for all sinks.
func (s *Store) runGroup(g *exportGroup, r *thanospb.SeriesRequest, selector string, matchers []*labels.Matcher) {
	defer g.cancel()
	timer := time.NewTimer(s.opts.CoalesceWait)
	select {
	case <-g.full:
	case <-timer.C:
	case <-g.ctx.Done():
	}
	timer.Stop()
	s.gmu.Lock()
	g.started = true
	if s.groups[g.key] == g {
		delete(s.groups, g.key)
	}
	sinks := slices.Clone(g.sinks)
	s.gmu.Unlock()
	defer close(g.done)

	gone := status.Error(codes.Canceled, "all requests of this export went away")
	if g.ctx.Err() != nil {
		g.err = gone
		return
	}
	// Bound concurrent exports: each one costs VictoriaMetrics memory.
	s.waiting.Inc()
	select {
	case s.sem <- struct{}{}:
		s.waiting.Dec()
	case <-g.ctx.Done():
		s.waiting.Dec()
		g.err = gone
		return
	}
	defer func() { <-s.sem }()
	s.exports.Inc()
	s.coalesced.Add(float64(len(sinks) - 1))

	availableMin, _ := s.timestamps()
	mint, maxt := max(r.GetMinTime(), availableMin), r.GetMaxTime()
	if mint > maxt {
		return
	}
	if !r.GetSkipChunks() {
		mint, maxt = s.alignToBucketWindows(mint, maxt)
	}
	if err := s.fill(g.ctx, r, selector, matchers, mint, maxt, sinks); err != nil {
		if g.ctx.Err() != nil {
			err = gone
		}
		g.err = err
	}
}

// alignToBucketWindows extends [mint, maxt] to whole windows where the window at
// either end is already in the bucket, so the chunks the bridge cuts for it are
// identical to the block's (a partial window would yield different chunks).
func (s *Store) alignToBucketWindows(mint, maxt int64) (int64, int64) {
	w := s.opts.ChunkWindow
	if w <= 0 || s.opts.InBucket == nil {
		return mint, maxt
	}
	if ws := floorTo(mint, w); ws < mint && s.opts.InBucket(ws) {
		mint = ws
	}
	if now := time.Now().UnixMilli(); maxt < now {
		if ws := floorTo(maxt, w); ws+w-1 > maxt && s.opts.InBucket(ws) {
			maxt = ws + w - 1
		}
	}
	return mint, maxt
}

func floorTo(t, step int64) int64 {
	q := t / step
	if t%step != 0 && t < 0 {
		q--
	}
	return q * step
}

// fill runs one VictoriaMetrics export and routes each series to the sinks
// whose shard it belongs to.
func (s *Store) fill(ctx context.Context, r *thanospb.SeriesRequest, selector string, matchers []*labels.Matcher, mint, maxt int64, sinks []*sink) error {
	without := r.GetWithoutReplicaLabels()
	route := func(out labels.Labels, rec extsort.Record, samples int) {
		for _, k := range sinks {
			if k.shard.Matches(out) {
				k.add(rec, samples)
			}
		}
	}
	if r.GetSkipChunks() {
		vmLimit := int(r.GetLimit())
		if len(sinks) > 1 || sinks[0].shard != nil {
			vmLimit = 0 // VM's limit would apply before the shard filter
		}
		lsets, err := s.vm.SeriesLabels(ctx, []string{selector}, mint, maxt, vmLimit)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		for _, l := range lsets {
			out := withExternal(l, s.opts.ExternalLabels, without)
			route(out, extsort.Record{Labels: out}, 0)
		}
		return nil
	}
	encode := func(lbls labels.Labels, ts []int64, vs []float64) error {
		out := withExternal(lbls, s.opts.ExternalLabels, without)
		route(out, extsort.Record{
			Labels: out,
			Chunks: xorchunk.EncodeWindows(nil, ts, vs, xorchunk.MaxSamplesPerChunk, s.opts.ChunkWindow),
		}, len(ts))
		return nil
	}
	if s.exportFormat() == vm.FormatNative {
		routed := false
		err := s.fillNative(ctx, selector, mint, maxt, func(lbls labels.Labels, ts []int64, vs []float64) error {
			routed = true
			return encode(lbls, ts, vs)
		})
		if !errors.Is(err, vm.ErrNativeFormat) {
			return unavailable(err)
		}
		if s.nativeFailed.CompareAndSwap(false, true) {
			s.nativeFallbacks.Inc()
			level.Warn(s.logger).Log("msg", "native export unusable, using the JSON export for Series() from now on", "err", err)
		}
		if routed { // the sinks already have part of the result: this request can't switch
			return unavailable(err)
		}
	}
	export := s.vm.Export // one line per series (VictoriaMetrics groups them in memory)
	if s.opts.ExportReduceMem || !hasExactName(matchers) {
		export = s.vm.ExportFragments // flat VM memory; fragments are merged by the sorter
	}
	return unavailable(export(ctx, []string{selector}, mint, maxt, func(vs *vm.Series) error {
		return encode(vs.Labels, vs.Timestamps, vs.Values)
	}))
}

// fillNative reads [mint, maxt] (inclusive) with the native export. It sends
// whole storage blocks, so samples outside the range are dropped here, and the
// fragments of a series (one per block) are joined before encoding.
func (s *Store) fillNative(ctx context.Context, selector string, mint, maxt int64, emit func(labels.Labels, []int64, []float64) error) error {
	add := emit
	var co *extsort.Coalescer
	if n := cmp.Or(s.opts.CoalesceSamples, DefaultStoreCoalesceSamples); n > 0 {
		co = extsort.NewCoalescer(n, emit)
		add = co.Add
	}
	err := s.vm.ExportNative(ctx, []string{selector}, mint, maxt, func(vs *vm.Series) error {
		// Decoded fragments are sorted and free of duplicate timestamps.
		lo, _ := slices.BinarySearch(vs.Timestamps, mint)
		hi, found := slices.BinarySearch(vs.Timestamps, maxt)
		if found {
			hi++
		}
		if lo >= hi {
			return nil
		}
		return add(vs.Labels, vs.Timestamps[lo:hi], vs.Values[lo:hi])
	})
	if err == nil && co != nil {
		err = co.Flush()
	}
	return err
}

// exportFormat is the configured format, or JSON after a native export failed.
func (s *Store) exportFormat() vm.ExportFormat {
	f := cmp.Or(s.opts.ExportFormat, vm.FormatNative)
	if f == vm.FormatNative && s.nativeFailed.Load() {
		return vm.FormatJSON
	}
	return f
}

// unavailable maps export errors to gRPC errors (sinks' own status errors pass).
func unavailable(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

// LabelNames implements StoreServer.
func (s *Store) LabelNames(ctx context.Context, r *thanospb.LabelNamesRequest) (_ *thanospb.LabelNamesResponse, err error) {
	start := time.Now()
	defer func() { s.observe("label_names", start, err) }()
	match, matchers, err := matchesExternalLabels(r.GetMatchers(), s.opts.ExternalLabels)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !match {
		return &thanospb.LabelNamesResponse{}, nil
	}
	availableMin, _ := s.timestamps()
	mint := max(r.GetStart(), availableMin)
	if mint > r.GetEnd() {
		return &thanospb.LabelNamesResponse{}, nil
	}
	var selectors []string
	if len(matchers) > 0 {
		selectors = []string{vm.Selector(matchers)}
	}
	names, err := s.vm.LabelNames(ctx, selectors, mint, r.GetEnd(), int(r.GetLimit()))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	if len(names) > 0 {
		s.opts.ExternalLabels.Range(func(l labels.Label) {
			if !slices.Contains(r.GetWithoutReplicaLabels(), l.Name) {
				names = append(names, l.Name)
			}
		})
		sort.Strings(names)
		names = slices.Compact(names)
		if l := int(r.GetLimit()); l > 0 && len(names) > l {
			names = names[:l] // the external labels came on top of VictoriaMetrics' limit
		}
	}
	return &thanospb.LabelNamesResponse{Names: names}, nil
}

// LabelValues implements StoreServer.
func (s *Store) LabelValues(ctx context.Context, r *thanospb.LabelValuesRequest) (_ *thanospb.LabelValuesResponse, err error) {
	start := time.Now()
	defer func() { s.observe("label_values", start, err) }()
	if r.GetLabel() == "" {
		return nil, status.Error(codes.InvalidArgument, "label name parameter cannot be empty")
	}
	if slices.Contains(r.GetWithoutReplicaLabels(), r.GetLabel()) {
		return &thanospb.LabelValuesResponse{}, nil
	}
	match, matchers, err := matchesExternalLabels(r.GetMatchers(), s.opts.ExternalLabels)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !match {
		return &thanospb.LabelValuesResponse{}, nil
	}
	availableMin, _ := s.timestamps()
	mint := max(r.GetStart(), availableMin)
	if mint > r.GetEnd() {
		return &thanospb.LabelValuesResponse{}, nil
	}
	var selectors []string
	if len(matchers) > 0 {
		selectors = []string{vm.Selector(matchers)}
	}

	// Values for an external label: the value itself, if any series matches.
	if v := s.opts.ExternalLabels.Get(r.GetLabel()); v != "" {
		if len(selectors) == 0 {
			return &thanospb.LabelValuesResponse{Values: []string{v}}, nil
		}
		ls, err := s.vm.SeriesLabels(ctx, selectors, mint, r.GetEnd(), 1)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		if len(ls) > 0 {
			return &thanospb.LabelValuesResponse{Values: []string{v}}, nil
		}
		return &thanospb.LabelValuesResponse{}, nil
	}

	vals, err := s.vm.LabelValues(ctx, r.GetLabel(), selectors, mint, r.GetEnd(), int(r.GetLimit()))
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	sort.Strings(vals)
	return &thanospb.LabelValuesResponse{Values: vals}, nil
}

func result(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

func (s *Store) observe(method string, start time.Time, err error) {
	s.duration.WithLabelValues(method).Observe(time.Since(start).Seconds())
	s.requests.WithLabelValues(method, result(err)).Inc()
	if err != nil {
		level.Warn(s.logger).Log("msg", "store request failed", "method", method, "err", err)
	}
}
