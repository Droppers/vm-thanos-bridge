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
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Droppers/vm-thanos-bridge/pkg/extsort"
	"github.com/Droppers/vm-thanos-bridge/pkg/nativehist"
	"github.com/Droppers/vm-thanos-bridge/pkg/shard"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// Options configures the store.
type Options struct {
	ExternalLabels labels.Labels
	ReplicaLabels  []string // labels eligible for WithoutReplicaLabels; nil uses external labels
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
	// epoch-aligned window like the uploaded blocks. 0 = no windows.
	ChunkWindow int64
	// InBucket reports whether the export should be extended to the whole
	// window starting at the given time (ms), so chunks match when the samples
	// are unchanged. May be nil.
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
	// NativeHistograms are the vmrange histogram layouts also served as
	// native histograms (see package nativehist); 0 disables it. The shipper
	// must convert the same layouts, or hand-offs would differ.
	NativeHistograms nativehist.Layouts
	// HistogramMetrics counts the conversions (may be nil).
	HistogramMetrics *nativehist.Metrics
}

// DefaultStoreCoalesceSamples is the default of Options.CoalesceSamples.
const DefaultStoreCoalesceSamples = 256 << 10

// Store serves recent data from VictoriaMetrics over the Thanos StoreAPI.
type Store struct {
	thanospb.UnimplementedStoreServer
	thanospb.UnimplementedInfoServer

	vm          *vm.Client
	opts        Options
	logger      *slog.Logger
	exportSlots chan struct{}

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

	histograms *nativehist.Catalog // nil unless NativeHistograms

	gmu    sync.Mutex
	groups map[exportKey]*exportGroup
}

// histogramCatalogTTL is how long the list of vmrange histograms is cached: a
// new histogram becomes available as a native histogram within this time.
const histogramCatalogTTL = time.Minute

var reqSeq atomic.Uint64

// New creates a Store.
func New(c *vm.Client, opts Options, logger *slog.Logger, reg prometheus.Registerer) *Store {
	if opts.TmpDir == "" {
		opts.TmpDir = filepath.Join(os.TempDir(), "vmbridge-store")
	}
	if opts.MaxConcurrentSeries <= 0 {
		opts.MaxConcurrentSeries = 4
	}
	if opts.ReplicaLabels == nil {
		opts.ExternalLabels.Range(func(l labels.Label) { opts.ReplicaLabels = append(opts.ReplicaLabels, l.Name) })
	}
	if opts.CoalesceWait <= 0 {
		opts.CoalesceWait = 100 * time.Millisecond
	}
	_ = os.RemoveAll(opts.TmpDir) // leftovers of requests interrupted by a restart
	f := promauto.With(reg)
	var hc *nativehist.Catalog
	if opts.NativeHistograms != 0 {
		hc = nativehist.NewCatalog(c, opts.NativeHistograms, histogramCatalogTTL)
	}
	return &Store{
		histograms:  hc,
		vm:          c,
		opts:        opts,
		logger:      logger,
		exportSlots: make(chan struct{}, opts.MaxConcurrentSeries),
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

func (s *Store) dropReplicaLabels(requested []string) []string {
	var drop []string
	for _, name := range requested {
		if slices.Contains(s.opts.ReplicaLabels, name) {
			drop = append(drop, name)
		}
	}
	slices.Sort(drop)
	return slices.Compact(drop)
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
	si := r.GetShardInfo()
	if n, i := si.GetTotalShards(), si.GetShardIndex(); n > 0 && (i < 0 || i >= n) {
		return status.Errorf(codes.InvalidArgument, "shard index %d outside [0,%d)", i, n)
	}
	dir := filepath.Join(s.opts.TmpDir, fmt.Sprintf("series-%d-%d", time.Now().UnixNano(), reqSeq.Add(1)))
	sorter := extsort.NewWithContext(ctx, dir, s.opts.SortBufferBytes, false)
	sorter.ChunkWindow = s.opts.ChunkWindow
	defer func() {
		if err := sorter.Close(); err != nil {
			s.logger.Warn("failed to clean up query spill files", "dir", dir, "err", err)
		}
	}()

	// Hash the labels as sent, after applying external and replica labels.
	k := &sink{sorter: sorter, maxSamples: s.opts.MaxSamplesPerRequest}
	if si.GetTotalShards() > 1 {
		k.shard = shard.New(si.GetBy(), si.GetLabels(), si.GetTotalShards(), si.GetShardIndex())
	}
	q := query{selector: vm.Selector(matchers), matchers: matchers, plan: s.histogramPlan(ctx, matchers)}
	without := s.dropReplicaLabels(r.GetWithoutReplicaLabels())
	g, leader := s.join(r, q.key(), without, k)
	if leader {
		go s.runGroup(g, r, q, without)
	}
	select {
	case <-g.done:
	case <-ctx.Done():
		k.leave() // wait for any active write before removing the sorter's files
		return status.FromContextError(ctx.Err()).Err()
	}
	if err := cmp.Or(k.err, g.err); err != nil {
		return err
	}
	if !r.GetSkipChunks() {
		s.samples.Observe(float64(k.samples))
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
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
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
				Raw: &thanospb.Chunk{Type: chunkType(c), Data: c.Data, Hash: xxhash.Sum64(c.Data)}}
		}
		batch = append(batch, &thanospb.Series{Labels: toLabelPB(rec.Labels), Chunks: aggr})
		sent++
		if len(batch) >= max(batchSize, 1) {
			return flush()
		}
		return nil
	})
	if err != nil && err != errLimit {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if _, ok := status.FromError(err); ok {
			return err
		}
		return sortError(err)
	}
	if err := flush(); err != nil {
		return err
	}
	s.series.Observe(float64(sent))
	s.spills.Add(float64(sorter.Runs()))
	s.fragments.Add(float64(sorter.Fragments))
	return nil
}

func chunkType(c xorchunk.Chunk) thanospb.Chunk_Encoding {
	switch c.Encoding() {
	case chunkenc.EncHistogram:
		return thanospb.Chunk_HISTOGRAM
	case chunkenc.EncFloatHistogram:
		return thanospb.Chunk_FLOAT_HISTOGRAM
	}
	return thanospb.Chunk_XOR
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

// query is what one export fetches: the series of the request's selector,
// plus the components of the native histograms it selects (plan, nil if none).
type query struct {
	selector string
	matchers []*labels.Matcher
	plan     *nativehist.Plan
}

func (q query) selectors() []string {
	if q.plan != nil && q.plan.Selector != "" {
		return []string{q.selector, q.plan.Selector}
	}
	return []string{q.selector}
}

func (q query) key() string {
	if q.plan == nil {
		return q.selector
	}
	return q.selector + "\x00" + q.plan.Key()
}

// histogramPlan returns how a request reaches the native histograms rebuilt
// from vmrange buckets, or nil (disabled, or it selects none). Without the
// list of histograms, the request is answered without them.
func (s *Store) histogramPlan(ctx context.Context, matchers []*labels.Matcher) *nativehist.Plan {
	if s.histograms == nil {
		return nil
	}
	mint := int64(0)
	if s.opts.Retention > 0 {
		mint = time.Now().Add(-s.opts.Retention).UnixMilli()
	}
	bases, err := s.histograms.Bases(ctx, mint)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("listing histograms failed, answering without native histograms", "err", err)
		}
		return nil
	}
	return nativehist.NewPlan(s.opts.NativeHistograms, bases, matchers)
}

// exportKey identifies shards that can share one export.
type exportKey struct {
	selector    string
	minT, maxT  int64 // as requested, before clamping to what is available
	skipChunks  bool
	without     string
	by          bool
	shardLabels string
	totalShards int64
}

func sortError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// sink is a request's buffer shared with an export goroutine.
type sink struct {
	shard      *shard.Matcher
	sorter     *extsort.Sorter
	maxSamples int64
	group      *exportGroup

	mu      sync.Mutex
	gone    bool
	err     error
	samples int64
}

func (k *sink) add(rec extsort.Record, samples int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.gone || k.err != nil {
		return
	}
	k.samples += int64(samples)
	if k.maxSamples > 0 && k.samples > k.maxSamples {
		k.err = status.Errorf(codes.ResourceExhausted, "query would return more than %d samples", k.maxSamples)
	} else if err := k.sorter.Add(rec); err != nil {
		k.err = sortError(err)
	}
	if k.err != nil {
		k.group.release()
	}
}

// leave waits for any ongoing write to the sorter before the caller closes it.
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
	key    exportKey
	sinks  []*sink // immutable once export starts
	full   chan struct{}
	done   chan struct{} // closed after err is set
	err    error
	ctx    context.Context // cancelled when no sink is interested anymore
	cancel context.CancelFunc
	active atomic.Int32
}

func (g *exportGroup) release() {
	if g.active.Add(-1) == 0 {
		g.cancel()
	}
}

func (g *exportGroup) tryAcquire() bool {
	// Zero is terminal: the last sink may have released its slot but not
	// called cancel yet. Checking ctx.Err alone would admit a doomed request.
	for n := g.active.Load(); n > 0; n = g.active.Load() {
		if g.active.CompareAndSwap(n, n+1) {
			return true
		}
	}
	return false
}

// join adds k to the pending group or creates one the caller needs to start.
func (s *Store) join(r *thanospb.SeriesRequest, selector string, without []string, k *sink) (*exportGroup, bool) {
	si := r.GetShardInfo()
	key := exportKey{selector: selector, minT: r.GetMinTime(), maxT: r.GetMaxTime(), skipChunks: r.GetSkipChunks(),
		without: strings.Join(without, "\xff"), by: si.GetBy(), shardLabels: strings.Join(si.GetLabels(), "\xff"), totalShards: si.GetTotalShards()}
	s.gmu.Lock()
	defer s.gmu.Unlock()
	if g := s.groups[key]; g != nil && g.tryAcquire() {
		g.sinks = append(g.sinks, k)
		k.group = g
		if int64(len(g.sinks)) == key.totalShards {
			close(g.full)
		}
		return g, false
	}
	ctx, cancel := context.WithCancel(context.Background())
	g := &exportGroup{key: key, sinks: []*sink{k}, full: make(chan struct{}), done: make(chan struct{}), ctx: ctx, cancel: cancel}
	g.active.Store(1)
	k.group = g
	if key.totalShards > 1 {
		s.groups[key] = g
	} else {
		close(g.full)
	}
	return g, true
}

func (s *Store) runGroup(g *exportGroup, r *thanospb.SeriesRequest, q query, without []string) {
	defer close(g.done)
	defer g.cancel()
	timer := time.NewTimer(s.opts.CoalesceWait)
	select {
	case <-g.full:
	case <-timer.C:
	case <-g.ctx.Done():
	}
	timer.Stop()
	s.gmu.Lock()
	if s.groups[g.key] == g {
		delete(s.groups, g.key)
	}
	s.gmu.Unlock()
	ctx := g.ctx
	if err := ctx.Err(); err != nil {
		g.err = status.FromContextError(err).Err()
		return
	}
	s.waiting.Inc()
	select {
	case s.exportSlots <- struct{}{}:
		s.waiting.Dec()
	case <-ctx.Done():
		s.waiting.Dec()
		g.err = status.FromContextError(ctx.Err()).Err()
		return
	}
	defer func() { <-s.exportSlots }()
	s.exports.Inc()
	s.coalesced.Add(float64(len(g.sinks) - 1))

	availableMin, _ := s.timestamps()
	mint, maxt := max(r.GetMinTime(), availableMin), r.GetMaxTime()
	if mint > maxt {
		return
	}
	if !r.GetSkipChunks() {
		mint, maxt = s.alignToBucketWindows(mint, maxt)
	}
	g.err = s.fill(ctx, r, q, without, mint, maxt, g.sinks)
}

// alignToBucketWindows extends [mint, maxt] to whole windows where the window at
// either end was uploaded, to reproduce the block's chunk cuts if the samples
// have not changed.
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

// fill runs one VictoriaMetrics export and routes each series to its sinks.
func (s *Store) fill(ctx context.Context, r *thanospb.SeriesRequest, q query, without []string, mint, maxt int64, sinks []*sink) error {
	plan := q.plan
	builder := labels.NewBuilder(labels.EmptyLabels())
	project := func(l labels.Labels) labels.Labels {
		builder.Reset(l)
		s.opts.ExternalLabels.Range(func(l labels.Label) { builder.Set(l.Name, l.Value) })
		for _, n := range without {
			builder.Del(n)
		}
		return builder.Labels()
	}
	route := func(rec extsort.Record, samples int) error {
		for _, k := range sinks {
			if k.shard.Matches(rec.Labels) {
				k.add(rec, samples)
			}
		}
		return ctx.Err()
	}
	if r.GetSkipChunks() {
		vmLimit := int(r.GetLimit())
		if len(sinks) > 1 || sinks[0].shard != nil {
			vmLimit = 0 // VM's limit would apply before the shard filter
		}
		for _, name := range without {
			if !s.opts.ExternalLabels.Has(name) {
				vmLimit = 0 // dropping stored labels can collapse series before the response limit
				break
			}
		}
		if plan != nil {
			vmLimit = 0 // histograms are added to and derived from VictoriaMetrics' series
		}
		return unavailable(s.vm.StreamSeriesLabels(ctx, q.selectors(), mint, maxt, vmLimit, func(l labels.Labels) error {
			if plan != nil {
				// Each bucket yields the histogram's labels; the sort merges them.
				if h, ok := plan.HistogramOf(l); ok {
					if err := route(extsort.Record{Labels: project(h)}, 0); err != nil {
						return err
					}
				}
				if !plan.MatchesRequest(l) {
					return nil
				}
			}
			return route(extsort.Record{Labels: project(l)}, 0)
		}))
	}
	var asm *nativehist.Assembler
	if plan != nil {
		dir := filepath.Join(s.opts.TmpDir, fmt.Sprintf("histograms-%d-%d", time.Now().UnixNano(), reqSeq.Add(1)))
		asm = nativehist.NewAssembler(ctx, plan.Layouts, plan.Bases, dir, s.opts.SortBufferBytes, s.opts.ChunkWindow)
		defer func() {
			if err := asm.Close(); err != nil {
				s.logger.Warn("failed to clean up histogram spill files", "dir", dir, "err", err)
			}
		}()
	}
	emit := func(l labels.Labels, ts []int64, vs []float64) error {
		if asm != nil {
			if err := asm.Offer(l, ts, vs); err != nil {
				return err
			}
			if !plan.MatchesRequest(l) {
				return ctx.Err() // only exported as a histogram component
			}
		}
		chks := xorchunk.EncodeWindows(nil, ts, vs, xorchunk.MaxSamplesPerChunk, s.opts.ChunkWindow)
		// Several sorters can receive the same record; they must not append
		// fragments into shared capacity.
		return route(extsort.Record{Labels: project(l), Chunks: chks[:len(chks):len(chks)]}, len(ts))
	}
	err := s.export(ctx, q, mint, maxt, emit)
	if err != nil || asm == nil {
		return err
	}
	err = asm.Finish(func(h labels.Labels, chks []xorchunk.Chunk, samples int) error {
		return route(extsort.Record{Labels: project(h), Chunks: chks}, samples)
	})
	s.opts.HistogramMetrics.Observe("store", asm.Stats)
	return unavailable(err)
}

// export streams the samples of q in [mint, maxt] into emit.
func (s *Store) export(ctx context.Context, q query, mint, maxt int64, emit func(labels.Labels, []int64, []float64) error) error {
	if s.exportFormat() == vm.FormatNative {
		emitted := false
		err := s.fillNative(ctx, q.selectors(), mint, maxt, func(lbls labels.Labels, ts []int64, vs []float64) error {
			emitted = true
			return emit(lbls, ts, vs)
		})
		if !errors.Is(err, vm.ErrNativeFormat) {
			return unavailable(err)
		}
		if s.nativeFailed.CompareAndSwap(false, true) {
			s.nativeFallbacks.Inc()
			s.logger.Warn("native export unusable, using the JSON export for Series() from now on", "err", err)
		}
		if emitted { // some results may already be buffered: this request can't switch
			return unavailable(err)
		}
	}
	export := s.vm.Export // one line per series (VictoriaMetrics groups them in memory)
	if s.opts.ExportReduceMem || !hasExactName(q.matchers) || q.plan != nil {
		export = s.vm.ExportFragments // flat VM memory; fragments are merged by the sorter
	}
	return unavailable(export(ctx, q.selectors(), mint, maxt, func(vs *vm.Series) error {
		return emit(vs.Labels, vs.Timestamps, vs.Values)
	}))
}

// fillNative trims the native export's whole storage blocks to [mint, maxt]
// (inclusive) and joins fragments of a series before encoding.
func (s *Store) fillNative(ctx context.Context, selectors []string, mint, maxt int64, emit func(labels.Labels, []int64, []float64) error) error {
	add := emit
	var co *extsort.Coalescer
	if n := cmp.Or(s.opts.CoalesceSamples, DefaultStoreCoalesceSamples); n > 0 {
		co = extsort.NewCoalescer(n, emit)
		add = co.Add
	}
	err := s.vm.ExportNative(ctx, selectors, mint, maxt, func(vs *vm.Series) error {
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
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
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
	drop := s.dropReplicaLabels(r.GetWithoutReplicaLabels())
	vmLimit := int(r.GetLimit())
	if vmLimit > 0 {
		vmLimit += min(len(drop), math.MaxInt-vmLimit) // these names may be filtered out below
	}
	names, err := s.vm.LabelNames(ctx, selectors, mint, r.GetEnd(), vmLimit)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	// Selected by name, native histograms aren't among VictoriaMetrics' series:
	// they have their buckets' labels, without vmrange.
	if plan := s.histogramPlan(ctx, matchers); plan != nil && plan.NameMatchers {
		extra, err := s.vm.LabelNames(ctx, []string{plan.BucketSelector}, mint, r.GetEnd(), vmLimit)
		if err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
		for _, n := range extra {
			if n != nativehist.LabelVMRange {
				names = append(names, n)
			}
		}
	}
	if len(names) > 0 {
		s.opts.ExternalLabels.Range(func(l labels.Label) {
			names = append(names, l.Name)
		})
		names = slices.DeleteFunc(names, func(n string) bool { return slices.Contains(drop, n) })
		sort.Strings(names)
		names = slices.Compact(names)
		if l := int(r.GetLimit()); l > 0 && len(names) > l {
			names = names[:l] // the external labels came on top of VictoriaMetrics' limit
		}
	}
	return &thanospb.LabelNamesResponse{Names: names}, nil
}

// histogramLabelValues adds the values the native histograms of plan have.
func (s *Store) histogramLabelValues(ctx context.Context, plan *nativehist.Plan, r *thanospb.LabelValuesRequest, mint int64, vals []string) ([]string, error) {
	name := r.GetLabel()
	switch {
	case name == labels.MetricName:
		// Their names: the histograms' buckets' names without _bucket.
		names, err := s.vm.LabelValues(ctx, name, []string{plan.BucketSelector}, mint, r.GetEnd(), 0)
		if err != nil {
			return nil, err
		}
		for _, n := range names {
			if b, ok := strings.CutSuffix(n, "_bucket"); ok {
				if _, ok := plan.Bases[b]; ok {
					vals = append(vals, b)
				}
			}
		}
	case name == nativehist.LabelVMRange || !plan.NameMatchers:
		return vals, nil // none, or already among the values of their buckets
	default:
		extra, err := s.vm.LabelValues(ctx, name, []string{plan.BucketSelector}, mint, r.GetEnd(), int(r.GetLimit()))
		if err != nil {
			return nil, err
		}
		vals = append(vals, extra...)
	}
	sort.Strings(vals)
	vals = slices.Compact(vals)
	if l := int(r.GetLimit()); l > 0 && len(vals) > l {
		vals = vals[:l]
	}
	return vals, nil
}

// LabelValues implements StoreServer.
func (s *Store) LabelValues(ctx context.Context, r *thanospb.LabelValuesRequest) (_ *thanospb.LabelValuesResponse, err error) {
	start := time.Now()
	defer func() { s.observe("label_values", start, err) }()
	if r.GetLabel() == "" {
		return nil, status.Error(codes.InvalidArgument, "label name parameter cannot be empty")
	}
	if slices.Contains(s.opts.ReplicaLabels, r.GetLabel()) && slices.Contains(r.GetWithoutReplicaLabels(), r.GetLabel()) {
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
	plan := s.histogramPlan(ctx, matchers)

	// Values for an external label: the value itself, if any series matches.
	if v := s.opts.ExternalLabels.Get(r.GetLabel()); v != "" {
		if len(selectors) == 0 {
			return &thanospb.LabelValuesResponse{Values: []string{v}}, nil
		}
		ls, err := s.vm.SeriesLabels(ctx, selectors, mint, r.GetEnd(), 1)
		if err == nil && len(ls) == 0 && plan != nil {
			ls, err = s.vm.SeriesLabels(ctx, []string{plan.BucketSelector}, mint, r.GetEnd(), 1)
		}
		if err != nil {
			return nil, unavailable(err)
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
	if plan != nil {
		if vals, err = s.histogramLabelValues(ctx, plan, r, mint, vals); err != nil {
			return nil, status.Error(codes.Unavailable, err.Error())
		}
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
		s.logger.Warn("store request failed", "method", method, "err", err)
	}
}
