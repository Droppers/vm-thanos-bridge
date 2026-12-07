// Package store implements the Thanos StoreAPI and InfoAPI on top of VictoriaMetrics,
// like the Thanos sidecar does for Prometheus.
//
// It only depends on the StoreAPI wire contract (protobuf generated from Thanos'
// .proto files into pkg/thanospb), not on Thanos' Go packages.
package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync/atomic"
	"time"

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
	// TmpDir receives sorted spill runs for large Series() results (results must be
	// streamed sorted by labels; VictoriaMetrics returns them unsorted).
	TmpDir string
	// SortBufferBytes is the in-memory budget per Series() call before spilling.
	SortBufferBytes int
	// ExportReduceMem forces reduce_mem_usage exports for every Series() call.
	// By default only broad selectors (no exact __name__) use it: it keeps VM's
	// memory flat, but live data then arrives in ~6x more fragments.
	ExportReduceMem bool
}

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
			Name: "vmbridge_store_series_waiting", Help: "Series() calls waiting for an export slot.",
		}),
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

	availableMin, _ := s.timestamps()
	mint, maxt := max(r.GetMinTime(), availableMin), r.GetMaxTime()
	if mint > maxt {
		return nil
	}
	selector := vm.Selector(matchers)

	// Bound concurrent exports: each one costs VictoriaMetrics memory.
	s.waiting.Inc()
	select {
	case s.sem <- struct{}{}:
		s.waiting.Dec()
	case <-ctx.Done():
		s.waiting.Dec()
		return status.FromContextError(ctx.Err()).Err()
	}
	defer func() { <-s.sem }()

	dir := filepath.Join(s.opts.TmpDir, fmt.Sprintf("series-%d-%d", time.Now().UnixNano(), reqSeq.Add(1)))
	sorter := extsort.New(dir, s.opts.SortBufferBytes, false)
	defer sorter.Close()

	// Vertical sharding: hash the labels as sent (external labels added,
	// replica labels removed), like Thanos' proxy would.
	var shardM *shard.Matcher
	if si := r.GetShardInfo(); si != nil {
		shardM = shard.New(si.GetBy(), si.GetLabels(), si.GetTotalShards(), si.GetShardIndex())
	}

	if r.GetSkipChunks() {
		vmLimit := int(r.GetLimit())
		if shardM != nil {
			vmLimit = 0 // VM's limit would apply before the shard filter
		}
		lsets, err := s.vm.SeriesLabels(ctx, []string{selector}, mint, maxt, vmLimit)
		if err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
		for _, l := range lsets {
			out := withExternal(l, s.opts.ExternalLabels, r.GetWithoutReplicaLabels())
			if !shardM.Matches(out) {
				continue
			}
			if err := sorter.Add(extsort.Record{Labels: out}); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
		}
	} else {
		export := s.vm.Export // one line per series (VictoriaMetrics groups them in memory)
		if s.opts.ExportReduceMem || !hasExactName(matchers) {
			export = s.vm.ExportFragments // flat VM memory; fragments are merged by the sorter
		}
		var total int64
		err := export(ctx, []string{selector}, mint, maxt, func(vs *vm.Series) error {
			out := withExternal(vs.Labels, s.opts.ExternalLabels, r.GetWithoutReplicaLabels())
			if !shardM.Matches(out) {
				return nil
			}
			total += int64(len(vs.Timestamps))
			if s.opts.MaxSamplesPerRequest > 0 && total > s.opts.MaxSamplesPerRequest {
				return status.Errorf(codes.ResourceExhausted, "query would return more than %d samples", s.opts.MaxSamplesPerRequest)
			}
			return sorter.Add(extsort.Record{
				Labels: out,
				Chunks: xorchunk.Encode(nil, vs.Timestamps, vs.Values, xorchunk.MaxSamplesPerChunk),
			})
		})
		if err != nil {
			if _, ok := status.FromError(err); ok {
				return err
			}
			return status.Error(codes.Unavailable, err.Error())
		}
		s.samples.Observe(float64(total))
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
		if limit > 0 && sent >= limit {
			return errLimit
		}
		aggr := make([]*thanospb.AggrChunk, len(rec.Chunks))
		for i, c := range rec.Chunks {
			aggr[i] = &thanospb.AggrChunk{MinTime: c.MinTime, MaxTime: c.MaxTime, Raw: &thanospb.Chunk{Type: thanospb.Chunk_XOR, Data: c.Data}}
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
