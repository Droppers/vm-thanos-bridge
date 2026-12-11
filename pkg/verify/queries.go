package verify

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/promql/parser"
)

// Query is a PromQL query with its relative tolerance against the reference.
type Query struct {
	Expr string  `json:"query"`
	Tol  float64 `json:"tolerance"`
}

var tolRe = regexp.MustCompile(`tol=([0-9.eE+-]+)`)

// promql parses the queries of the query file, with Prometheus' default options.
var promql = parser.NewParser(parser.Options{})

// ParseQueries reads one query per line; a comment containing "tol=x" sets
// the tolerance of the next query (tools/parity.py format).
func ParseQueries(r io.Reader, defaultTol float64) ([]Query, error) {
	var out []Query
	tol := -1.0
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case line == "":
		case strings.HasPrefix(line, "#"):
			if m := tolRe.FindStringSubmatch(line); m != nil {
				v, err := strconv.ParseFloat(m[1], 64)
				if err != nil {
					return nil, fmt.Errorf("bad tolerance %q", m[1])
				}
				tol = v
			}
		default:
			q := Query{Expr: line, Tol: defaultTol}
			if tol >= 0 {
				q.Tol = tol
			}
			out = append(out, q)
			tol = -1
		}
	}
	return out, sc.Err()
}

// QueryOptions configures the query checks.
type QueryOptions struct {
	QueryURL string // Thanos Query of the stack under test
	// FrontendURL is the Query Frontend ("" = skip that check). Both sides are
	// queried with dedup=false: penalty deduplication of HA replicas depends on
	// where a (sub)query starts, so with dedup a split query legitimately differs
	// (the Prometheus stack shows the same). Without dedup the frontend does not
	// cache, so this checks splitting and sharding exactly.
	FrontendURL string
	// FrontendSplitInterval is the frontend's --query-range.split-interval. Query is
	// split the same way for the comparison: the first range of a (sub)query depends on
	// its start in Thanos (Prometheus + sidecar shows the same), so only equally split
	// queries can be compared exactly. 0 = no split.
	FrontendSplitInterval time.Duration
	ReferenceURL          string // Thanos Query of the reference stack ("" = skip that check)
	// ReplicaLabel of the reference stack (default prometheus_replica): its replicas are
	// compared with each other as a baseline for the tolerance check (scrape timing makes
	// e.g. apiserver rates differ between Prometheus replicas as much as from vmx).
	ReplicaLabel string
	Queries      []Query
	Range        time.Duration // default 6h
	Step         time.Duration // default 60s
	Offset       time.Duration // end = now - Offset (default 2m)
	DropLabels   []string      // ignored when matching series with the reference
	AbsTol       float64       // default 1e-9
	Timeout      time.Duration // per query (default 2m)
}

// QueryResult is the outcome of one query in the last round.
type QueryResult struct {
	Query     string       `json:"query"`
	Tolerance float64      `json:"tolerance"`
	Frontend  *PointResult `json:"frontend,omitempty"`
	Reference *PointResult `json:"reference,omitempty"`
	// Baseline compares the reference's replicas with each other (same tolerance).
	Baseline *PointResult `json:"baseline,omitempty"`
}

// PointResult compares the points of two range query results.
type PointResult struct {
	Error       string  `json:"error,omitempty"`
	Series      int     `json:"series"`
	OnlyHere    int     `json:"series_only_vmx"`
	OnlyThere   int     `json:"series_only_other"`
	Points      int     `json:"points"`
	BadPoints   int     `json:"bad_points"`
	MaxRelDiff  float64 `json:"max_rel_diff"`
	FirstBadKey string  `json:"first_bad,omitempty"`
}

// QueryChecker runs the query checks.
type QueryChecker struct {
	opts   QueryOptions
	hc     *http.Client
	logger log.Logger

	checks   *prometheus.CounterVec
	points   *prometheus.CounterVec
	bad      *prometheus.CounterVec
	lastBad  *prometheus.GaugeVec
	lastRel  *prometheus.GaugeVec
	lastTime prometheus.Gauge
	duration *prometheus.HistogramVec

	mu   sync.Mutex
	last []QueryResult
}

// NewQueryChecker creates a QueryChecker.
func NewQueryChecker(opts QueryOptions, logger log.Logger, reg prometheus.Registerer) *QueryChecker {
	if opts.Range <= 0 {
		opts.Range = 6 * time.Hour
	}
	if opts.Step <= 0 {
		opts.Step = time.Minute
	}
	if opts.Offset <= 0 {
		opts.Offset = 2 * time.Minute
	}
	if opts.AbsTol <= 0 {
		opts.AbsTol = 1e-9
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Minute
	}
	if opts.ReplicaLabel == "" {
		opts.ReplicaLabel = "prometheus_replica"
	}
	f := promauto.With(reg)
	return &QueryChecker{
		opts: opts, hc: &http.Client{Timeout: opts.Timeout}, logger: logger,
		checks: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_query_checks_total",
			Help: "Query comparisons by check (frontend: Query vs Query Frontend, exact; reference: vs the reference stack, with tolerance; baseline: the reference's replicas with each other, same tolerance) and result."},
			[]string{"check", "result"}),
		points: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_query_points_total", Help: "Points compared."}, []string{"check"}),
		bad: f.NewCounterVec(prometheus.CounterOpts{Name: "vmverify_query_bad_points_total",
			Help: "Points that differ (beyond the tolerance) or exist on one side only."}, []string{"check"}),
		lastBad: f.NewGaugeVec(prometheus.GaugeOpts{Name: "vmverify_query_last_bad_points",
			Help: "Bad points per query in the last round."}, []string{"check", "query"}),
		lastRel: f.NewGaugeVec(prometheus.GaugeOpts{Name: "vmverify_query_last_max_rel_diff",
			Help: "Largest relative difference per query in the last round."}, []string{"check", "query"}),
		lastTime: f.NewGauge(prometheus.GaugeOpts{Name: "vmverify_query_last_round_timestamp_seconds", Help: "End of the last round."}),
		duration: f.NewHistogramVec(prometheus.HistogramOpts{Name: "vmverify_query_duration_seconds", Help: "Range query duration by endpoint.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2.5, 12)}, []string{"endpoint"}),
	}
}

// Last returns the results of the last round.
func (c *QueryChecker) Last() []QueryResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.last)
}

// Run runs a round every interval until ctx is done.
func (c *QueryChecker) Run(ctx context.Context, every time.Duration) {
	for ctx.Err() == nil {
		c.Round(ctx, time.Now())
		sleep(ctx, every)
	}
}

// matrix maps series keys to timestamp -> value (as returned, a string).
type matrix map[string]map[int64]string

// Round evaluates every query once, with the range ending at now - Offset.
func (c *QueryChecker) Round(ctx context.Context, now time.Time) []QueryResult {
	step := c.opts.Step.Milliseconds()
	end := now.Add(-c.opts.Offset).UnixMilli() / step * step
	start := end - c.opts.Range.Milliseconds()
	var out []QueryResult
	for _, q := range c.opts.Queries {
		qr := QueryResult{Query: q.Expr, Tolerance: q.Tol}
		vmx, err := c.rangeQuery(ctx, "query", c.opts.QueryURL, q.Expr, start, end, nil, nil)
		if c.opts.FrontendURL != "" {
			noDedup := url.Values{"dedup": {"false"}}
			raw, rawErr := c.splitRangeQuery(ctx, q.Expr, start, end, noDedup)
			qr.Frontend = c.check(ctx, "frontend", q, raw, rawErr, start, end, c.opts.FrontendURL, nil, -1, noDedup)
		}
		if c.opts.ReferenceURL != "" {
			qr.Reference = c.check(ctx, "reference", q, vmx, err, start, end, c.opts.ReferenceURL, c.opts.DropLabels, q.Tol, nil)
			qr.Baseline = c.baseline(ctx, q, start, end)
		}
		out = append(out, qr)
	}
	c.lastTime.Set(float64(end) / 1000)
	c.mu.Lock()
	c.last = out
	c.mu.Unlock()
	return out
}

// check compares vmx's result with the other endpoint's (tol < 0: exact).
func (c *QueryChecker) check(ctx context.Context, check string, q Query, vmx matrix, vmxErr error, start, end int64,
	other string, drop []string, tol float64, params url.Values) *PointResult {
	if vmxErr != nil {
		c.checks.WithLabelValues(check, "error").Inc()
		level.Warn(c.logger).Log("msg", "query failed", "check", check, "endpoint", "query", "query", q.Expr, "err", vmxErr)
		return &PointResult{Error: "vmx: " + vmxErr.Error()}
	}
	m, err := c.rangeQuery(ctx, check, other, q.Expr, start, end, drop, params)
	if err != nil {
		c.checks.WithLabelValues(check, "error").Inc()
		level.Warn(c.logger).Log("msg", "query failed", "check", check, "query", q.Expr, "err", err)
		return &PointResult{Error: err.Error()}
	}
	if len(drop) > 0 {
		vmx = dropLabels(vmx, drop)
	}
	r := comparePoints(vmx, m, tol, c.opts.AbsTol)
	c.points.WithLabelValues(check).Add(float64(r.Points))
	c.bad.WithLabelValues(check).Add(float64(r.BadPoints))
	c.lastBad.WithLabelValues(check, q.Expr).Set(float64(r.BadPoints))
	c.lastRel.WithLabelValues(check, q.Expr).Set(r.MaxRelDiff)
	if r.BadPoints > 0 {
		c.checks.WithLabelValues(check, "mismatch").Inc()
		level.Warn(c.logger).Log("msg", "query mismatch", "check", check, "query", q.Expr, "tolerance", tol, "bad_points", r.BadPoints,
			"points", r.Points, "series_only_vmx", r.OnlyHere, "series_only_other", r.OnlyThere, "max_rel_diff", r.MaxRelDiff, "first", r.FirstBadKey)
	} else {
		c.checks.WithLabelValues(check, "ok").Inc()
	}
	return r
}

// dropLabels re-keys a matrix without the given labels (keys are label strings
// produced by seriesKey).
// baseline compares the reference stack's replicas with each other: the query is
// rewritten to keep the replica label through aggregations and run without dedup.
func (c *QueryChecker) baseline(ctx context.Context, q Query, start, end int64) *PointResult {
	expr, err := groupByReplica(q.Expr, c.opts.ReplicaLabel)
	if err != nil {
		return &PointResult{Error: err.Error()}
	}
	m, err := c.rangeQuery(ctx, "baseline", c.opts.ReferenceURL, expr, start, end, nil, url.Values{"dedup": {"false"}})
	if err != nil {
		c.checks.WithLabelValues("baseline", "error").Inc()
		return &PointResult{Error: err.Error()}
	}
	// Split by replica (series keys without the replica and dropped labels).
	byReplica := map[string]matrix{}
	for k, pts := range m {
		var lbls map[string]string
		_ = json.Unmarshal([]byte(k), &lbls)
		r := lbls[c.opts.ReplicaLabel]
		delete(lbls, c.opts.ReplicaLabel)
		for _, d := range c.opts.DropLabels {
			delete(lbls, d)
		}
		if byReplica[r] == nil {
			byReplica[r] = matrix{}
		}
		byReplica[r][seriesKey(lbls)] = pts
	}
	// The two replicas with the most points (not e.g. the compactor's deduplicated
	// blocks, which carry their own replica value and cover only older data).
	points := func(m matrix) (n int) {
		for _, pts := range m {
			n += len(pts)
		}
		return n
	}
	replicas := make([]string, 0, len(byReplica))
	for r := range byReplica {
		replicas = append(replicas, r)
	}
	sort.Slice(replicas, func(i, j int) bool {
		if pi, pj := points(byReplica[replicas[i]]), points(byReplica[replicas[j]]); pi != pj {
			return pi > pj
		}
		return replicas[i] < replicas[j]
	})
	if len(replicas) < 2 {
		return &PointResult{Error: fmt.Sprintf("need 2 replicas, got %v", replicas)}
	}
	// Only where both replicas have a value: gaps are restarts, not differences in the data.
	r := comparePointsCommon(byReplica[replicas[0]], byReplica[replicas[1]], q.Tol, c.opts.AbsTol)
	c.points.WithLabelValues("baseline").Add(float64(r.Points))
	c.bad.WithLabelValues("baseline").Add(float64(r.BadPoints))
	c.lastBad.WithLabelValues("baseline", q.Expr).Set(float64(r.BadPoints))
	c.lastRel.WithLabelValues("baseline", q.Expr).Set(r.MaxRelDiff)
	if r.BadPoints > 0 {
		c.checks.WithLabelValues("baseline", "mismatch").Inc()
	} else {
		c.checks.WithLabelValues("baseline", "ok").Inc()
	}
	return r
}

// groupByReplica rewrites a query so the replica label survives aggregations
// (added to "by" groupings and "on" vector matching).
func groupByReplica(expr, label string) (string, error) {
	e, err := promql.ParseExpr(expr)
	if err != nil {
		return "", err
	}
	parser.Inspect(e, func(n parser.Node, _ []parser.Node) error {
		switch x := n.(type) {
		case *parser.AggregateExpr:
			if !x.Without && !slices.Contains(x.Grouping, label) {
				x.Grouping = append(x.Grouping, label)
			}
		case *parser.BinaryExpr:
			if vm := x.VectorMatching; vm != nil && vm.On && len(vm.MatchingLabels) > 0 && !slices.Contains(vm.MatchingLabels, label) {
				vm.MatchingLabels = append(vm.MatchingLabels, label)
			}
		}
		return nil
	})
	return e.String(), nil
}

func dropLabels(m matrix, drop []string) matrix {
	out := matrix{}
	for k, pts := range m {
		var lbls map[string]string
		_ = json.Unmarshal([]byte(k), &lbls)
		for _, d := range drop {
			delete(lbls, d)
		}
		nk := seriesKey(lbls)
		if out[nk] == nil {
			out[nk] = map[int64]string{}
		}
		for t, v := range pts {
			out[nk][t] = v
		}
	}
	return out
}

func seriesKey(lbls map[string]string) string {
	b, _ := json.Marshal(lbls) // map keys are sorted
	return string(b)
}

func (c *QueryChecker) rangeQuery(ctx context.Context, endpoint, base, expr string, start, end int64, drop []string, params url.Values) (matrix, error) {
	form := url.Values{"query": {expr}, "start": {fmtSec(start)}, "end": {fmtSec(end)}, "step": {fmtSec(c.opts.Step.Milliseconds())}}
	for k, v := range params {
		form[k] = v
	}
	t0 := time.Now()
	defer func() { c.duration.WithLabelValues(endpoint).Observe(time.Since(t0).Seconds()) }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+"/api/v1/query_range", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var r struct {
		Status   string   `json:"status"`
		Error    string   `json:"error"`
		Warnings []string `json:"warnings"`
		Data     struct {
			ResultType string `json:"resultType"`
			Result     []struct {
				Metric map[string]string    `json:"metric"`
				Values [][2]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("%s: %s: %.200s", resp.Status, err, body)
	}
	if r.Status != "success" {
		return nil, fmt.Errorf("%s: %s", resp.Status, r.Error)
	}
	var partial []string
	for _, w := range r.Warnings {
		if !strings.HasPrefix(w, "PromQL info:") && !strings.HasPrefix(w, "PromQL warning:") { // annotations, not missing data
			partial = append(partial, w)
		}
	}
	if len(partial) > 0 {
		return nil, fmt.Errorf("partial result: %s", strings.Join(partial, "; "))
	}
	m := matrix{}
	for _, s := range r.Data.Result {
		for _, d := range drop {
			delete(s.Metric, d)
		}
		k := seriesKey(s.Metric)
		if m[k] == nil {
			m[k] = map[int64]string{}
		}
		for _, p := range s.Values {
			t, err := strconv.ParseFloat(string(p[0]), 64)
			if err != nil {
				return nil, err
			}
			var v string
			if err := json.Unmarshal(p[1], &v); err != nil {
				return nil, err
			}
			m[k][int64(math.Round(t*1000))] = v
		}
	}
	return m, nil
}

// splitRangeQuery runs a range query on Query split like the frontend splits it
// and merges the results.
func (c *QueryChecker) splitRangeQuery(ctx context.Context, expr string, start, end int64, params url.Values) (matrix, error) {
	out := matrix{}
	for _, r := range splitRanges(start, end, c.opts.Step.Milliseconds(), c.opts.FrontendSplitInterval.Milliseconds()) {
		m, err := c.rangeQuery(ctx, "query", c.opts.QueryURL, expr, r[0], r[1], nil, params)
		if err != nil {
			return nil, err
		}
		for k, pts := range m {
			if out[k] == nil {
				out[k] = map[int64]string{}
			}
			for t, v := range pts {
				out[k][t] = v
			}
		}
	}
	return out, nil
}

// splitRanges splits [start, end] like Thanos Query Frontend (splitQuery and
// nextIntervalBoundary in pkg/queryfrontend/split_by_interval.go).
func splitRanges(start, end, step, interval int64) [][2]int64 {
	if interval <= 0 || start >= end {
		return [][2]int64{{start, end}}
	}
	next := func(t int64) int64 {
		startOfNext := (t/interval + 1) * interval
		target := startOfNext - (startOfNext-t)%step
		if target == startOfNext {
			target -= step
		}
		return target
	}
	var out [][2]int64
	for s := start; s < end; s = next(s) + step {
		e := next(s)
		if e+step >= end {
			e = end
		}
		out = append(out, [2]int64{s, e})
	}
	return out
}

func fmtSec(ms int64) string { return strconv.FormatFloat(float64(ms)/1000, 'f', -1, 64) }

func parseVal(s string) float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return math.NaN()
	}
	return v
}

// comparePointsCommon is comparePoints restricted to the points both have.
func comparePointsCommon(a, b matrix, tol, abs float64) *PointResult {
	ca, cb := matrix{}, matrix{}
	for k, pa := range a {
		pb, ok := b[k]
		if !ok {
			continue
		}
		for t, v := range pa {
			if w, ok := pb[t]; ok {
				if ca[k] == nil {
					ca[k], cb[k] = map[int64]string{}, map[int64]string{}
				}
				ca[k][t], cb[k][t] = v, w
			}
		}
	}
	return comparePoints(ca, cb, tol, abs)
}

// comparePoints compares two matrices. tol < 0 means exact (string equality).
func comparePoints(a, b matrix, tol, abs float64) *PointResult {
	r := &PointResult{}
	note := func(format string, args ...any) {
		if r.FirstBadKey == "" {
			r.FirstBadKey = fmt.Sprintf(format, args...)
		}
	}
	keys := make([]string, 0, len(a))
	for k := range a {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		pa := a[k]
		pb, ok := b[k]
		if !ok {
			r.OnlyHere++
			r.BadPoints += len(pa)
			note("series %s only in vmx", k)
			continue
		}
		r.Series++
		for t, va := range pa {
			vb, ok := pb[t]
			r.Points++
			if !ok {
				r.BadPoints++
				note("%s t=%d only in vmx", k, t)
				continue
			}
			if tol < 0 {
				if va != vb {
					r.BadPoints++
					note("%s t=%d %s vs %s", k, t, va, vb)
				}
				continue
			}
			x, y := parseVal(va), parseVal(vb)
			if !(math.IsNaN(x) || math.IsNaN(y)) && max(math.Abs(x), math.Abs(y)) > 0 {
				r.MaxRelDiff = max(r.MaxRelDiff, math.Abs(x-y)/max(math.Abs(x), math.Abs(y)))
			}
			if !closeEnough(x, y, tol, abs) {
				r.BadPoints++
				note("%s t=%d %s vs %s", k, t, va, vb)
			}
		}
		for t := range pb {
			if _, ok := pa[t]; !ok {
				r.Points++
				r.BadPoints++
				note("%s t=%d only in the other", k, t)
			}
		}
	}
	for k, pb := range b {
		if _, ok := a[k]; !ok {
			r.OnlyThere++
			r.BadPoints += len(pb)
			note("series %s only in the other", k)
		}
	}
	return r
}

func closeEnough(a, b, rel, abs float64) bool {
	if math.IsNaN(a) && math.IsNaN(b) {
		return true
	}
	if math.IsInf(a, 0) || math.IsInf(b, 0) {
		return a == b
	}
	d := math.Abs(a - b)
	return d <= abs || d <= rel*max(math.Abs(a), math.Abs(b))
}
