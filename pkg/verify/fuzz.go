package verify

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
)

// FuzzOptions configures the differential fuzzer.
type FuzzOptions struct {
	// ExternalLabels of the replica under test. Every request matches them, so
	// the reference (Store Gateway) only answers from that replica's blocks.
	ExternalLabels labels.Labels
	// MaxSeries: requests selecting more series are re-rolled (default 2000). The
	// count is itself limited, so broad matchers stay cheap for the reference.
	MaxSeries int
	// MaxSamples: the time range is shrunk to stay below this estimate (default 1M).
	MaxSamples int64
	// ScrapeInterval is used for the sample estimate (default 30s).
	ScrapeInterval time.Duration
	// MaxAge bounds how far back requests go (stay inside VictoriaMetrics'
	// retention; default 40h).
	MaxAge time.Duration
	// ChunkWindow is the block duration; ranges often start/end at its
	// boundaries (default 2h).
	ChunkWindow time.Duration
	// Timeout per request (default 2m).
	Timeout time.Duration
	// Seed for the random generator (0 = time based).
	Seed int64
	// RecheckDelay: a case with differences is run again after this delay; if the
	// recheck is clean, the differences are counted as transient (e.g. a block being
	// replaced in Store Gateway at that moment). Default 30s; negative disables it.
	RecheckDelay time.Duration
}

func (o *FuzzOptions) defaults() {
	if o.MaxSeries <= 0 {
		o.MaxSeries = 2000
	}
	if o.MaxSamples <= 0 {
		o.MaxSamples = 1_000_000
	}
	if o.ScrapeInterval <= 0 {
		o.ScrapeInterval = 30 * time.Second
	}
	if o.MaxAge <= 0 {
		o.MaxAge = 40 * time.Hour
	}
	if o.ChunkWindow <= 0 {
		o.ChunkWindow = 2 * time.Hour
	}
	if o.Timeout <= 0 {
		o.Timeout = 2 * time.Minute
	}
	if o.Seed == 0 {
		o.Seed = time.Now().UnixNano()
	}
	if o.RecheckDelay == 0 {
		o.RecheckDelay = 30 * time.Second
	}
}

type interval struct{ min, max int64 } // ms, inclusive

// Report describes a failed case.
type Report struct {
	Time     time.Time `json:"time"`
	API      string    `json:"api"`
	Request  string    `json:"request"`
	Raw      string    `json:"raw_request"`
	RefError string    `json:"reference_error,omitempty"`
	Error    string    `json:"bridge_error,omitempty"`
	Result   *Result   `json:"result,omitempty"`
	// Recheck is the result of the same requests after FuzzOptions.RecheckDelay;
	// Transient means the recheck found no difference.
	Recheck   *Result `json:"recheck,omitempty"`
	Transient bool    `json:"transient,omitempty"`
}

// Fuzzer sends the same random StoreAPI requests to a reference (Thanos Store
// Gateway over the blocks the bridge uploaded) and to the bridge code
// (answering from VictoriaMetrics), and compares the answers.
type Fuzzer struct {
	ref     thanospb.StoreClient
	refInfo thanospb.InfoClient
	cand    thanospb.StoreClient
	opts    FuzzOptions
	logger  log.Logger
	rnd     *rand.Rand // fuzz goroutine only
	m       *fuzzMetrics

	names   []string // metric names (fuzz goroutine only)
	namesAt time.Time

	mu       sync.Mutex
	blocks   []interval // time ranges of the replica's blocks in the reference
	coverage []interval // blocks within [now-MaxAge, now-1m] without the oldest window: requests are drawn from these
	covAt    time.Time
	reports  []Report
}

type fuzzMetrics struct {
	cases      *prometheus.CounterVec
	mismatches *prometheus.CounterVec
	transient  *prometheus.CounterVec
	info       *prometheus.CounterVec
	series     *prometheus.CounterVec
	samples    prometheus.Counter
	duration   *prometheus.HistogramVec
	coverage   prometheus.Gauge
	last       prometheus.Gauge
}

// NewFuzzer creates a fuzzer. cand may be set later with SetCandidate (the
// in-process bridge needs the fuzzer's InBucket).
func NewFuzzer(ref thanospb.StoreClient, refInfo thanospb.InfoClient, cand thanospb.StoreClient, opts FuzzOptions, logger log.Logger, reg prometheus.Registerer) *Fuzzer {
	opts.defaults()
	f := promauto.With(reg)
	return &Fuzzer{
		ref: ref, refInfo: refInfo, cand: cand, opts: opts, logger: logger,
		rnd: rand.New(rand.NewSource(opts.Seed)),
		m: &fuzzMetrics{
			cases: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_fuzz_cases_total",
				Help: "Fuzz cases by API and result (ok, mismatch, mismatch_transient, error_reference, error_vm_unavailable, skipped)."}, []string{"api", "result"}),
			mismatches: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_fuzz_mismatches_total",
				Help: "Differences between bridge and reference by kind (series or samples, see kind) that persisted in the recheck."}, []string{"api", "kind"}),
			transient: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_fuzz_transient_mismatches_total",
				Help: "Differences that were gone when the case was run again after the recheck delay."}, []string{"api", "kind"}),
			info: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_fuzz_expected_differences_total",
				Help: "Known, expected differences by kind."}, []string{"api", "kind"}),
			series: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_fuzz_series_compared_total",
				Help: "Series (or label names/values) compared."}, []string{"api"}),
			samples: f.NewCounter(prometheus.CounterOpts{Name: "vmverify_fuzz_samples_compared_total",
				Help: "Samples compared."}),
			duration: f.NewHistogramVec(prometheus.HistogramOpts{Name: "vmverify_fuzz_request_duration_seconds",
				Help: "Request duration by side.", Buckets: prometheus.ExponentialBuckets(0.005, 2.5, 12)}, []string{"side"}),
			coverage: f.NewGauge(prometheus.GaugeOpts{Name: "vmverify_fuzz_coverage_hours",
				Help: "Hours of the replica's data in the reference that requests are drawn from."}),
			last: f.NewGauge(prometheus.GaugeOpts{Name: "vmverify_fuzz_last_case_timestamp_seconds",
				Help: "Time of the last completed case."}),
		},
	}
}

// SetCandidate sets the StoreAPI under test.
func (f *Fuzzer) SetCandidate(c thanospb.StoreClient) { f.cand = c }

// InBucket reports whether the window starting at ws is in the reference
// (for the in-process bridge: cut chunks like the uploaded blocks).
func (f *Fuzzer) InBucket(ws int64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	we := ws + f.opts.ChunkWindow.Milliseconds() - 1
	for _, iv := range f.blocks {
		if ws >= iv.min && we <= iv.max {
			return true
		}
	}
	return false
}

// Reports returns the most recent failed cases.
func (f *Fuzzer) Reports() []Report {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reports)
}

func (f *Fuzzer) addReport(r Report) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, r)
	if len(f.reports) > 200 {
		f.reports = slices.Delete(f.reports, 0, len(f.reports)-200)
	}
}

// RefreshCoverage reads which time ranges of the replica the reference has
// (Store Gateway: one TSDBInfo per run of adjacent blocks and label set).
func (f *Fuzzer) RefreshCoverage(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
	defer cancel()
	info, err := f.refInfo.Info(ctx, &thanospb.InfoRequest{})
	if err != nil {
		return fmt.Errorf("reference info: %w", err)
	}
	now := time.Now()
	var ivs []interval
	for _, ti := range info.GetStore().GetTsdbInfos() {
		ls := zlabels(ti.GetLabels().GetLabels())
		match := true
		f.opts.ExternalLabels.Range(func(l labels.Label) { match = match && ls.Get(l.Name) == l.Value })
		if match {
			ivs = append(ivs, interval{ti.GetMinTime(), ti.GetMaxTime() - 1}) // block MaxTime is exclusive
		}
	}
	slices.SortFunc(ivs, func(a, b interval) int { return int(a.min - b.min) })
	var blocks []interval
	for _, iv := range ivs {
		if n := len(blocks); n > 0 && iv.min <= blocks[n-1].max+1 {
			blocks[n-1].max = max(blocks[n-1].max, iv.max)
			continue
		}
		blocks = append(blocks, iv)
	}
	lo, hi := now.Add(-f.opts.MaxAge).UnixMilli(), now.Add(-time.Minute).UnixMilli()
	if len(blocks) > 0 && blocks[0].min < now.Add(-12*time.Hour).UnixMilli() {
		// The oldest window of a long coverage is the next one Store Gateway drops
		// (24h after its deletion mark): a request drawn from it could race with that.
		lo = max(lo, blocks[0].min+f.opts.ChunkWindow.Milliseconds())
	}
	var merged []interval
	var total int64
	for _, b := range blocks {
		if iv := (interval{max(b.min, lo), min(b.max, hi)}); iv.max-iv.min >= 60_000 {
			merged = append(merged, iv)
			total += iv.max - iv.min + 1
		}
	}
	f.mu.Lock()
	f.blocks, f.coverage, f.covAt = blocks, merged, now
	f.mu.Unlock()
	f.m.coverage.Set(float64(total) / 3.6e6)
	if len(merged) == 0 {
		return errors.New("the reference has no data of the replica in range (no matching TSDB infos)")
	}
	return nil
}

func (f *Fuzzer) coverageSnapshot() ([]interval, time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.coverage), f.covAt
}

// Run runs cases until ctx is done, pausing between them.
func (f *Fuzzer) Run(ctx context.Context, pause time.Duration) {
	for ctx.Err() == nil {
		if _, at := f.coverageSnapshot(); time.Since(at) > time.Minute {
			if err := f.RefreshCoverage(ctx); err != nil {
				level.Warn(f.logger).Log("msg", "coverage refresh failed", "err", err)
				sleep(ctx, 30*time.Second)
				continue
			}
		}
		f.Case(ctx)
		sleep(ctx, pause)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// ---------------------------------------------------------------------------
// Request generation

const nonexistent = "vmverify_nonexistent"

func (f *Fuzzer) pick(n int) int { return f.rnd.Intn(n) }

func (f *Fuzzer) chance(p float64) bool { return f.rnd.Float64() < p }

func floorTo(t, step int64) int64 {
	q := t / step
	if t%step != 0 && t < 0 {
		q--
	}
	return q * step
}

// pickRange draws a time range inside the coverage, often starting or ending
// at (or 1ms next to) a block window boundary.
func (f *Fuzzer) pickRange(cov []interval) (int64, int64) {
	var total int64
	for _, iv := range cov {
		total += iv.max - iv.min + 1
	}
	x := f.rnd.Int63n(total)
	iv := cov[0]
	for _, c := range cov {
		if x < c.max-c.min+1 {
			iv = c
			break
		}
		x -= c.max - c.min + 1
	}
	span := iv.max - iv.min
	var length int64
	switch p := f.rnd.Float64(); {
	case p < 0.25:
		length = 1000 + f.rnd.Int63n(15*60_000) // up to 15m
	case p < 0.6:
		length = 15*60_000 + f.rnd.Int63n(165*60_000) // 15m..3h
	case p < 0.85:
		length = 3*3_600_000 + f.rnd.Int63n(9*3_600_000) // 3h..12h
	default:
		length = span
	}
	length = min(length, span)
	mint := iv.min + f.rnd.Int63n(span-length+1)
	maxt := mint + length
	w := f.opts.ChunkWindow.Milliseconds()
	snap := func(t int64) int64 {
		b := floorTo(t, w) + []int64{-1, 0, 0, 1}[f.pick(4)]
		if f.chance(0.5) {
			b += w
		}
		return min(max(b, iv.min), iv.max)
	}
	if f.chance(0.3) {
		mint = snap(mint)
	}
	if f.chance(0.3) {
		maxt = snap(maxt)
	}
	if mint > maxt {
		mint, maxt = maxt, mint
	}
	return mint, maxt
}

func eq(n, v string) *thanospb.LabelMatcher {
	return &thanospb.LabelMatcher{Type: thanospb.LabelMatcher_EQ, Name: n, Value: v}
}

func matcher(t thanospb.LabelMatcher_Type, n, v string) *thanospb.LabelMatcher {
	return &thanospb.LabelMatcher{Type: t, Name: n, Value: v}
}

func (f *Fuzzer) extMatchers() []*thanospb.LabelMatcher {
	var out []*thanospb.LabelMatcher
	f.opts.ExternalLabels.Range(func(l labels.Label) {
		if f.chance(0.85) {
			out = append(out, eq(l.Name, l.Value))
		} else {
			out = append(out, matcher(thanospb.LabelMatcher_RE, l.Name, regexp.QuoteMeta(l.Value)+"|"+nonexistent))
		}
	})
	return out
}

func (f *Fuzzer) nameMatcher(metric string) *thanospb.LabelMatcher {
	switch p := f.rnd.Float64(); {
	case p < 0.6:
		return eq(labels.MetricName, metric)
	case p < 0.75: // prefix (the series cap re-rolls prefixes selecting too much)
		rm := []rune(metric)
		k := max(1, len(rm)*2/3)
		k += f.pick(len(rm) - k + 1)
		return matcher(thanospb.LabelMatcher_RE, labels.MetricName, regexp.QuoteMeta(string(rm[:k]))+".*")
	case p < 0.85 && len(f.names) > 0:
		other := f.names[f.pick(len(f.names))]
		return matcher(thanospb.LabelMatcher_RE, labels.MetricName, regexp.QuoteMeta(metric)+"|"+regexp.QuoteMeta(other))
	case p < 0.92:
		return matcher(thanospb.LabelMatcher_RE, labels.MetricName, regexp.QuoteMeta(metric)+"|"+nonexistent)
	default:
		return matcher(thanospb.LabelMatcher_RE, labels.MetricName, "(?i)"+regexp.QuoteMeta(strings.ToUpper(metric)))
	}
}

func (f *Fuzzer) alternation(vs []string) string {
	n := 1 + f.pick(min(3, len(vs)))
	parts := make([]string, n)
	for i := range parts {
		parts[i] = regexp.QuoteMeta(vs[f.pick(len(vs))])
	}
	return strings.Join(parts, "|")
}

func (f *Fuzzer) labelMatcher(lnames []string, values func(string) []string) *thanospb.LabelMatcher {
	if len(lnames) == 0 || f.chance(0.1) {
		switch f.pick(4) {
		case 0:
			return eq(nonexistent, "") // matches every series
		case 1:
			return matcher(thanospb.LabelMatcher_NEQ, nonexistent, "") // matches none
		case 2:
			return matcher(thanospb.LabelMatcher_RE, nonexistent, ".*")
		default:
			return matcher(thanospb.LabelMatcher_RE, nonexistent, "x.*")
		}
	}
	l := lnames[f.pick(len(lnames))]
	vs := values(l)
	if len(vs) == 0 {
		return matcher(thanospb.LabelMatcher_RE, l, ".+")
	}
	v := vs[f.pick(len(vs))]
	rv := []rune(v) // substrings must stay valid UTF-8
	switch f.pick(12) {
	case 0, 1:
		return eq(l, v)
	case 2:
		return matcher(thanospb.LabelMatcher_NEQ, l, v)
	case 3:
		return matcher(thanospb.LabelMatcher_RE, l, f.alternation(vs))
	case 4:
		return matcher(thanospb.LabelMatcher_RE, l, regexp.QuoteMeta(string(rv[:f.pick(len(rv)+1)]))+".*")
	case 5:
		return matcher(thanospb.LabelMatcher_NRE, l, f.alternation(vs))
	case 6:
		return matcher(thanospb.LabelMatcher_RE, l, ".*")
	case 7:
		return matcher(thanospb.LabelMatcher_RE, l, ".+")
	case 8:
		return eq(l, "") // series without the label
	case 9:
		return matcher(thanospb.LabelMatcher_NEQ, l, "")
	case 10:
		return matcher(thanospb.LabelMatcher_RE, l, "(?i)"+regexp.QuoteMeta(strings.ToUpper(v)))
	default: // contains
		i := f.pick(len(rv) + 1)
		j := i + f.pick(len(rv)-i+1)
		return matcher(thanospb.LabelMatcher_RE, l, ".*"+regexp.QuoteMeta(string(rv[i:j]))+".*")
	}
}

// caseInput is the data a case is generated from.
type caseInput struct {
	mint, maxt int64
	metric     string
	lnames     []string // label names of the metric (without __name__ and external labels)
	values     func(string) []string
}

func (f *Fuzzer) refreshNames(ctx context.Context, cov []interval) error {
	if len(f.names) > 0 && time.Since(f.namesAt) < 10*time.Minute {
		return nil
	}
	resp, err := f.ref.LabelValues(ctx, &thanospb.LabelValuesRequest{Label: labels.MetricName, Start: cov[0].min, End: cov[len(cov)-1].max,
		Matchers: f.extMatchers(), PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT})
	if err != nil {
		return fmt.Errorf("metric names: %w", err)
	}
	if len(resp.GetValues()) == 0 {
		return errors.New("the reference returned no metric names")
	}
	f.names, f.namesAt = resp.GetValues(), time.Now()
	return nil
}

func (f *Fuzzer) input(ctx context.Context, cov []interval) (*caseInput, error) {
	if err := f.refreshNames(ctx, cov); err != nil {
		return nil, err
	}
	in := &caseInput{metric: f.names[f.pick(len(f.names))]}
	in.mint, in.maxt = f.pickRange(cov)
	base := append([]*thanospb.LabelMatcher{eq(labels.MetricName, in.metric)}, f.extMatchers()...)
	resp, err := f.ref.LabelNames(ctx, &thanospb.LabelNamesRequest{Start: in.mint, End: in.maxt, Matchers: base,
		PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT})
	if err != nil {
		return nil, fmt.Errorf("label names: %w", err)
	}
	for _, n := range resp.GetNames() {
		if n != labels.MetricName && f.opts.ExternalLabels.Get(n) == "" {
			in.lnames = append(in.lnames, n)
		}
	}
	cache := map[string][]string{}
	in.values = func(l string) []string {
		if vs, ok := cache[l]; ok {
			return vs
		}
		resp, err := f.ref.LabelValues(ctx, &thanospb.LabelValuesRequest{Label: l, Start: in.mint, End: in.maxt, Matchers: base,
			PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT})
		if err != nil {
			level.Debug(f.logger).Log("msg", "label values", "label", l, "err", err)
		}
		cache[l] = resp.GetValues()
		return cache[l]
	}
	return in, nil
}

func (f *Fuzzer) matchers(in *caseInput) []*thanospb.LabelMatcher {
	ms := append([]*thanospb.LabelMatcher{f.nameMatcher(in.metric)}, f.extMatchers()...)
	n := []int{0, 0, 0, 0, 1, 1, 1, 2, 2, 3}[f.pick(10)]
	for range n {
		ms = append(ms, f.labelMatcher(in.lnames, in.values))
	}
	f.rnd.Shuffle(len(ms), func(i, j int) { ms[i], ms[j] = ms[j], ms[i] })
	return ms
}

func (f *Fuzzer) withoutReplica(p float64) []string {
	if !f.chance(p) {
		return nil
	}
	var out []string
	f.opts.ExternalLabels.Range(func(l labels.Label) { out = append(out, l.Name) })
	return out
}

// ---------------------------------------------------------------------------
// Cases

func (f *Fuzzer) record(api string, rep *Report) {
	res := rep.Result
	switch {
	case rep.RefError != "":
		f.m.cases.WithLabelValues(api, "error_reference").Inc()
		return
	case res == nil:
		return
	}
	for k, v := range res.Info {
		f.m.info.WithLabelValues(api, k).Add(float64(v))
	}
	f.m.series.WithLabelValues(api).Add(float64(res.Series))
	f.m.samples.Add(float64(res.Samples))
	f.m.last.SetToCurrentTime()
	if res.OK() {
		f.m.cases.WithLabelValues(api, "ok").Inc()
		return
	}
	result, counter, lvl, msg := "mismatch", f.m.mismatches, level.Warn(f.logger), "mismatch"
	if rep.Transient {
		result, counter, lvl, msg = "mismatch_transient", f.m.transient, level.Info(f.logger), "transient mismatch (recheck clean)"
	}
	f.m.cases.WithLabelValues(api, result).Inc()
	for k, v := range res.Mismatches {
		counter.WithLabelValues(api, k).Add(float64(v))
	}
	rep.API, rep.Time = api, time.Now()
	f.addReport(*rep)
	kv := []any{"msg", msg, "api", api, "request", rep.Request, "mismatches", fmt.Sprint(res.Mismatches)}
	if len(res.Examples) > 0 {
		kv = append(kv, "example", fmt.Sprintf("%s %s: %s", res.Examples[0].Kind, res.Examples[0].Series, res.Examples[0].Detail))
	}
	if rep.Error != "" {
		kv = append(kv, "bridge_error", rep.Error)
	}
	lvl.Log(kv...)
}

// outcome of running one request (with all its shards) against both sides.
type outcome struct {
	result      *Result
	refErr      string // the reference failed: nothing to compare
	unavailable string // VictoriaMetrics was unavailable: nothing to compare
	bridgeErr   string
}

// finish records a case; a case with differences is first run again (again)
// after the recheck delay to tell transient from persistent differences.
func (f *Fuzzer) finish(ctx context.Context, api string, rep *Report, o outcome, again func() outcome) *Report {
	switch {
	case o.refErr != "":
		rep.RefError = o.refErr
		f.record(api, rep)
		return rep
	case o.unavailable != "":
		rep.Error = o.unavailable
		return f.unavailable(api, rep)
	}
	rep.Result, rep.Error = o.result, o.bridgeErr
	if !rep.Result.OK() && f.opts.RecheckDelay > 0 {
		sleep(ctx, f.opts.RecheckDelay)
		if r := again(); r.refErr == "" && r.unavailable == "" {
			rep.Recheck, rep.Transient = r.result, r.result.OK()
		}
	}
	f.record(api, rep)
	return rep
}

// Replay runs a reported case (Report.API and Report.Raw, e.g. from the
// /mismatches page) again and returns the comparison.
func (f *Fuzzer) Replay(ctx context.Context, rep Report) (*Result, error) {
	var o outcome
	switch {
	case strings.HasPrefix(rep.API, "series"):
		req := &thanospb.SeriesRequest{}
		if err := protojson.Unmarshal([]byte(rep.Raw), req); err != nil {
			return nil, err
		}
		o = f.runSeries(ctx, req, false)
	case rep.API == "label_names":
		req := &thanospb.LabelNamesRequest{}
		if err := protojson.Unmarshal([]byte(rep.Raw), req); err != nil {
			return nil, err
		}
		o = f.runLabelNames(ctx, req)
	case rep.API == "label_values":
		req := &thanospb.LabelValuesRequest{}
		if err := protojson.Unmarshal([]byte(rep.Raw), req); err != nil {
			return nil, err
		}
		o = f.runLabelValues(ctx, req)
	default:
		return nil, fmt.Errorf("unknown api %q", rep.API)
	}
	switch {
	case o.refErr != "":
		return nil, fmt.Errorf("reference: %s", o.refErr)
	case o.unavailable != "":
		return nil, fmt.Errorf("VictoriaMetrics unavailable: %s", o.unavailable)
	}
	return o.result, nil
}

// Case runs one random case and returns its report (nil if skipped).
func (f *Fuzzer) Case(ctx context.Context) *Report {
	cov, _ := f.coverageSnapshot()
	if len(cov) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*f.opts.Timeout)
	defer cancel()
	switch p := f.rnd.Float64(); {
	case p < 0.7:
		return f.seriesCase(ctx, cov)
	case p < 0.8:
		return f.labelNamesCase(ctx, cov)
	default:
		return f.labelValuesCase(ctx, cov)
	}
}

// unavailable reports whether the bridge failed because VictoriaMetrics could
// not be reached (restarts, overload): not a difference in the data.
func unavailable(err error) bool {
	return err != nil && status.Code(err) == codes.Unavailable
}

func (f *Fuzzer) unavailable(api string, rep *Report) *Report {
	f.m.cases.WithLabelValues(api, "error_vm_unavailable").Inc()
	level.Warn(f.logger).Log("msg", "VictoriaMetrics unavailable", "api", api, "err", rep.Error)
	return nil
}

func (f *Fuzzer) skipped(api, reason string) *Report {
	f.m.cases.WithLabelValues(api, "skipped").Inc()
	level.Debug(f.logger).Log("msg", "case skipped", "api", api, "reason", reason)
	return nil
}

func describeMatchers(ms []*thanospb.LabelMatcher) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		op := map[thanospb.LabelMatcher_Type]string{thanospb.LabelMatcher_EQ: "=", thanospb.LabelMatcher_NEQ: "!=",
			thanospb.LabelMatcher_RE: "=~", thanospb.LabelMatcher_NRE: "!~"}[m.GetType()]
		parts[i] = fmt.Sprintf("%s%s%q", m.GetName(), op, m.GetValue())
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func describeRange(mint, maxt int64) string {
	return fmt.Sprintf("%s..%s (%s)", time.UnixMilli(mint).UTC().Format("01-02T15:04:05.000"),
		time.UnixMilli(maxt).UTC().Format("01-02T15:04:05.000"), time.Duration(maxt-mint)*time.Millisecond)
}

func rawJSON(m proto.Message) string {
	b, _ := protojson.MarshalOptions{UseProtoNames: true}.Marshal(m)
	return string(b)
}

func (f *Fuzzer) timed(side string, fn func() error) error {
	start := time.Now()
	err := fn()
	f.m.duration.WithLabelValues(side).Observe(time.Since(start).Seconds())
	return err
}

func (f *Fuzzer) series(ctx context.Context, side string, c thanospb.StoreClient, r *thanospb.SeriesRequest) (*seriesSet, error) {
	var set *seriesSet
	err := f.timed(side, func() error {
		ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
		defer cancel()
		stream, err := c.Series(ctx, r)
		if err != nil {
			return err
		}
		set, err = collectSeries(stream, r.GetMinTime(), r.GetMaxTime(), r.GetSkipChunks())
		return err
	})
	return set, err
}

// countSeries counts the reference's series for the matchers, up to MaxSeries+1
// (a limited request keeps broad matchers cheap for Store Gateway).
func (f *Fuzzer) countSeries(ctx context.Context, mint, maxt int64, ms []*thanospb.LabelMatcher) (int, error) {
	set, err := f.series(ctx, "reference", f.ref, &thanospb.SeriesRequest{MinTime: mint, MaxTime: maxt, Matchers: ms,
		SkipChunks: true, Limit: int64(f.opts.MaxSeries) + 1, PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT})
	if err != nil {
		return 0, err
	}
	return len(set.series), nil
}

// boundedMatchers draws matchers selecting at most MaxSeries series (several
// attempts, then only the external labels and the metric name).
func (f *Fuzzer) boundedMatchers(ctx context.Context, in *caseInput) ([]*thanospb.LabelMatcher, error) {
	for range 5 {
		ms := f.matchers(in)
		n, err := f.countSeries(ctx, in.mint, in.maxt, ms)
		if err != nil {
			return nil, err
		}
		if n <= f.opts.MaxSeries {
			return ms, nil
		}
	}
	return append([]*thanospb.LabelMatcher{eq(labels.MetricName, in.metric)}, f.extMatchers()...), nil
}

func (f *Fuzzer) seriesCase(ctx context.Context, cov []interval) *Report {
	const api0 = "series"
	// Draw requests until one selects a manageable number of series.
	var (
		in *caseInput
		ms []*thanospb.LabelMatcher
		n  int
	)
	for attempt := 0; ; attempt++ {
		if attempt == 5 {
			return f.skipped(api0, "no request with a manageable number of series")
		}
		var err error
		if in, err = f.input(ctx, cov); err != nil {
			return f.skipped(api0, err.Error())
		}
		ms = f.matchers(in)
		if n, err = f.countSeries(ctx, in.mint, in.maxt, ms); err != nil {
			return f.skipped(api0, "count: "+err.Error())
		}
		if n > f.opts.MaxSeries || (n == 0 && !f.chance(0.2)) {
			continue
		}
		break
	}
	// Bound the work: shrink the range to the sample budget.
	if est := int64(max(n, 1)) * ((in.maxt-in.mint)/f.opts.ScrapeInterval.Milliseconds() + 1); est > f.opts.MaxSamples {
		in.maxt = in.mint + max(60_000, f.opts.MaxSamples/int64(max(n, 1))*f.opts.ScrapeInterval.Milliseconds())
	}

	req := &thanospb.SeriesRequest{
		MinTime: in.mint, MaxTime: in.maxt, Matchers: ms,
		SkipChunks:              f.chance(0.15),
		WithoutReplicaLabels:    f.withoutReplica(0.3),
		ResponseBatchSize:       []int64{0, 1, 7, 64, 256}[f.pick(5)],
		PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT,
	}
	if f.chance(0.1) {
		req.Limit = 1 + f.rnd.Int63n(int64(n)+2)
	}
	sharded := f.chance(0.25)
	if sharded {
		si := &thanospb.ShardInfo{TotalShards: 2 + f.rnd.Int63n(5), By: f.chance(0.5)}
		pool := append(slices.Clone(in.lnames), labels.MetricName)
		k := f.pick(3)
		if si.By {
			k = 1 + f.pick(2)
		}
		for range k {
			if l := pool[f.pick(len(pool))]; !slices.Contains(si.Labels, l) {
				si.Labels = append(si.Labels, l)
			}
		}
		req.ShardInfo = si
	}
	api := api0
	if sharded {
		api += "_sharded"
	}
	if req.SkipChunks {
		api += "_skip_chunks"
	}

	desc := fmt.Sprintf("%s %s skip_chunks=%v without=%v limit=%d batch=%d", describeMatchers(ms), describeRange(req.MinTime, req.MaxTime),
		req.SkipChunks, req.WithoutReplicaLabels, req.Limit, req.ResponseBatchSize)
	if si := req.ShardInfo; si != nil {
		desc += fmt.Sprintf(" shards=%d by=%v labels=%v", si.GetTotalShards(), si.GetBy(), si.GetLabels())
	}
	rep := &Report{Request: desc, Raw: rawJSON(req)}

	concurrent := req.ShardInfo != nil && f.chance(0.5)
	return f.finish(ctx, api, rep, f.runSeries(ctx, req, concurrent), func() outcome { return f.runSeries(ctx, req, concurrent) })
}

// runSeries runs a Series request on both sides, one request per shard (all
// shards at once for the bridge if concurrent: they then share one export).
func (f *Fuzzer) runSeries(ctx context.Context, req *thanospb.SeriesRequest, concurrent bool) outcome {
	reqs := []*thanospb.SeriesRequest{req}
	if si := req.ShardInfo; si != nil {
		reqs = nil
		for i := range si.GetTotalShards() {
			r := proto.Clone(req).(*thanospb.SeriesRequest)
			r.ShardInfo.ShardIndex = i
			reqs = append(reqs, r)
		}
	}
	// The reference is always asked without limit (see compareLimited).
	refSets := make([]*seriesSet, len(reqs))
	for i, r := range reqs {
		if r.Limit > 0 {
			r = proto.Clone(r).(*thanospb.SeriesRequest)
			r.Limit = 0
		}
		set, err := f.series(ctx, "reference", f.ref, r)
		if err != nil {
			return outcome{refErr: err.Error()}
		}
		refSets[i] = set
	}
	candSets := make([]*seriesSet, len(reqs))
	candErrs := make([]error, len(reqs))
	if len(reqs) > 1 && concurrent {
		var wg sync.WaitGroup
		for i, r := range reqs {
			wg.Go(func() { candSets[i], candErrs[i] = f.series(ctx, "bridge", f.cand, r) })
		}
		wg.Wait()
	} else {
		for i, r := range reqs {
			candSets[i], candErrs[i] = f.series(ctx, "bridge", f.cand, r)
		}
	}
	o := outcome{result: newResult()}
	for i := range reqs {
		if candErrs[i] != nil {
			if unavailable(candErrs[i]) {
				return outcome{unavailable: candErrs[i].Error()}
			}
			o.bridgeErr = candErrs[i].Error()
			o.result.mismatch(KindErrorBridge, "", 1, "%v", candErrs[i])
			continue
		}
		if req.Limit > 0 {
			o.result.merge(compareLimited(refSets[i], candSets[i], req.SkipChunks, int(req.Limit)))
		} else {
			o.result.merge(compareSeries(refSets[i], candSets[i], req.SkipChunks))
		}
	}
	return o
}

func (f *Fuzzer) labelNamesCase(ctx context.Context, cov []interval) *Report {
	const api = "label_names"
	in, err := f.input(ctx, cov)
	if err != nil {
		return f.skipped(api, err.Error())
	}
	req := &thanospb.LabelNamesRequest{Start: in.mint, End: in.maxt, WithoutReplicaLabels: f.withoutReplica(0.3),
		PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT}
	if f.chance(0.7) {
		if req.Matchers, err = f.boundedMatchers(ctx, in); err != nil {
			return f.skipped(api, "count: "+err.Error())
		}
	} else {
		req.Matchers = f.extMatchers()
	}
	if f.chance(0.1) {
		req.Limit = 1 + f.rnd.Int63n(20)
	}
	rep := &Report{Raw: rawJSON(req), Request: fmt.Sprintf("%s %s without=%v limit=%d", describeMatchers(req.Matchers),
		describeRange(req.Start, req.End), req.WithoutReplicaLabels, req.Limit)}
	return f.finish(ctx, api, rep, f.runLabelNames(ctx, req), func() outcome { return f.runLabelNames(ctx, req) })
}

func (f *Fuzzer) runLabelNames(ctx context.Context, req *thanospb.LabelNamesRequest) outcome {
	var refResp, candResp *thanospb.LabelNamesResponse
	var err error
	if err := f.timed("reference", func() error {
		ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
		defer cancel()
		refResp, err = f.ref.LabelNames(ctx, req)
		return err
	}); err != nil {
		return outcome{refErr: err.Error()}
	}
	err = f.timed("bridge", func() error {
		ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
		defer cancel()
		candResp, err = f.cand.LabelNames(ctx, req)
		return err
	})
	return f.stringsOutcome(err, func() *Result { return compareStrings(refResp.GetNames(), candResp.GetNames(), int(req.Limit)) })
}

func (f *Fuzzer) stringsOutcome(err error, compare func() *Result) outcome {
	switch {
	case unavailable(err):
		return outcome{unavailable: err.Error()}
	case err != nil:
		o := outcome{result: newResult(), bridgeErr: err.Error()}
		o.result.mismatch(KindErrorBridge, "", 1, "%v", err)
		return o
	}
	return outcome{result: compare()}
}

func (f *Fuzzer) labelValuesCase(ctx context.Context, cov []interval) *Report {
	const api = "label_values"
	in, err := f.input(ctx, cov)
	if err != nil {
		return f.skipped(api, err.Error())
	}
	req := &thanospb.LabelValuesRequest{Start: in.mint, End: in.maxt, WithoutReplicaLabels: f.withoutReplica(0.2),
		PartialResponseStrategy: thanospb.PartialResponseStrategy_ABORT}
	switch p := f.rnd.Float64(); {
	case p < 0.6 && len(in.lnames) > 0:
		req.Label = in.lnames[f.pick(len(in.lnames))]
	case p < 0.75:
		req.Label = labels.MetricName
	case p < 0.9 && f.opts.ExternalLabels.Len() > 0:
		var names []string
		f.opts.ExternalLabels.Range(func(l labels.Label) { names = append(names, l.Name) })
		req.Label = names[f.pick(len(names))]
	default:
		req.Label = nonexistent
	}
	if f.chance(0.7) {
		if req.Matchers, err = f.boundedMatchers(ctx, in); err != nil {
			return f.skipped(api, "count: "+err.Error())
		}
	} else {
		req.Matchers = f.extMatchers()
	}
	if f.chance(0.1) {
		req.Limit = 1 + f.rnd.Int63n(20)
	}
	rep := &Report{Raw: rawJSON(req), Request: fmt.Sprintf("label=%s %s %s without=%v limit=%d", req.Label, describeMatchers(req.Matchers),
		describeRange(req.Start, req.End), req.WithoutReplicaLabels, req.Limit)}
	return f.finish(ctx, api, rep, f.runLabelValues(ctx, req), func() outcome { return f.runLabelValues(ctx, req) })
}

func (f *Fuzzer) runLabelValues(ctx context.Context, req *thanospb.LabelValuesRequest) outcome {
	var refResp, candResp *thanospb.LabelValuesResponse
	var err error
	if err := f.timed("reference", func() error {
		ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
		defer cancel()
		refResp, err = f.ref.LabelValues(ctx, req)
		return err
	}); err != nil {
		return outcome{refErr: err.Error()}
	}
	err = f.timed("bridge", func() error {
		ctx, cancel := context.WithTimeout(ctx, f.opts.Timeout)
		defer cancel()
		candResp, err = f.cand.LabelValues(ctx, req)
		return err
	})
	return f.stringsOutcome(err, func() *Result { return compareStrings(refResp.GetValues(), candResp.GetValues(), int(req.Limit)) })
}
