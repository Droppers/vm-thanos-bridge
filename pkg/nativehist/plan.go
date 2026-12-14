package nativehist

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// vmLayoutRegexp matches every vmrange of the VictoriaMetrics layout.
var vmLayoutRegexp = func() string {
	alts := make([]string, 0, len(vmRangeIndex))
	for s := range vmRangeIndex {
		alts = append(alts, regexp.QuoteMeta(s))
	}
	slices.Sort(alts)
	return strings.Join(alts, "|")
}()

// FetchBases returns the names (without _bucket) of the histograms with
// vmrange buckets of the given layouts between mint and maxt. VictoriaMetrics
// answers this from its index (label values of __name__ for series with a
// vmrange label).
func FetchBases(ctx context.Context, c *vm.Client, l Layouts, mint, maxt int64) (map[string]struct{}, error) {
	var sel string
	switch l {
	case 0:
		return nil, nil
	case VictoriaMetrics:
		sel = `{` + LabelVMRange + `=~"` + vmLayoutRegexp + `"}`
	case Exponential:
		sel = `{` + LabelVMRange + `!="",` + LabelVMRange + `!~"` + vmLayoutRegexp + `"}`
	default:
		sel = `{` + LabelVMRange + `!=""}`
	}
	names, err := c.LabelValues(ctx, labels.MetricName, []string{sel}, mint, maxt, 0)
	if err != nil {
		return nil, err
	}
	bases := make(map[string]struct{}, len(names))
	for _, n := range names {
		if b, ok := strings.CutSuffix(n, "_bucket"); ok && b != "" {
			bases[b] = struct{}{}
		}
	}
	return bases, nil
}

// Catalog caches FetchBases for the StoreAPI, which needs it for every
// request that could select a histogram.
type Catalog struct {
	vm      *vm.Client
	layouts Layouts
	ttl     time.Duration

	mu    sync.Mutex
	bases map[string]struct{}
	at    time.Time
}

// NewCatalog returns a Catalog of histograms of the given layouts that
// refreshes after ttl.
func NewCatalog(c *vm.Client, l Layouts, ttl time.Duration) *Catalog {
	return &Catalog{vm: c, layouts: l, ttl: ttl}
}

// Bases returns the cached histogram names, fetched for [mint, now] when the
// cache is older than the TTL. Concurrent callers wait for one fetch.
func (c *Catalog) Bases(ctx context.Context, mint int64) (map[string]struct{}, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bases != nil && time.Since(c.at) < c.ttl {
		return c.bases, nil
	}
	b, err := FetchBases(ctx, c.vm, c.layouts, mint, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}
	c.bases, c.at = b, time.Now()
	return b, nil
}

// Plan says how a request with the given matchers reaches the native
// histograms it selects. A nil Plan selects none.
type Plan struct {
	Layouts Layouts
	// Bases are the histograms the name matchers allow.
	Bases map[string]struct{}
	// Selector selects their components, in addition to the request's own
	// selector; empty when the request's selector already selects them.
	Selector string
	// BucketSelector selects only their vmrange buckets (label APIs).
	BucketSelector string
	// NameMatchers says whether the request has matchers on __name__ (then the
	// components' label names and values are not already in its results).
	NameMatchers bool

	matchers []*labels.Matcher
	key      string
}

// Key identifies the plan (requests with equal keys can share an export).
func (p *Plan) Key() string {
	if p == nil {
		return ""
	}
	return p.key
}

// NewPlan returns the plan for a request with matchers ms (external labels
// already removed), or nil if no histogram in bases can match.
func NewPlan(layouts Layouts, bases map[string]struct{}, ms []*labels.Matcher) *Plan {
	if layouts == 0 || len(bases) == 0 {
		return nil
	}
	var names, other []*labels.Matcher
	ownSelectsComponents := true
	for _, m := range ms {
		switch m.Name {
		case labels.MetricName:
			names = append(names, m)
		case LabelVMRange:
			// The histogram has no vmrange label; its buckets do.
			if !m.Matches("") {
				return nil
			}
			ownSelectsComponents = false
		default:
			other = append(other, m)
		}
	}
	p := &Plan{Layouts: layouts, Bases: map[string]struct{}{}, NameMatchers: len(names) > 0, matchers: ms}
	for b := range bases {
		if matchesAll(names, b) {
			p.Bases[b] = struct{}{}
		}
	}
	if len(p.Bases) == 0 {
		return nil
	}
	sorted := make([]string, 0, len(p.Bases))
	for b := range p.Bases {
		sorted = append(sorted, regexp.QuoteMeta(b))
	}
	slices.Sort(sorted)
	alt := "(?:" + strings.Join(sorted, "|") + ")"
	p.key = layouts.String() + "\x00" + alt
	if len(names) > 0 || !ownSelectsComponents {
		comp := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, alt+"_(?:bucket|count|sum)")}
		p.Selector = vm.Selector(append(comp, other...))
	}
	bm := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, alt+"_bucket"),
		labels.MustNewMatcher(labels.MatchNotEqual, LabelVMRange, "")}
	p.BucketSelector = vm.Selector(append(bm, other...))
	return p
}

func matchesAll(ms []*labels.Matcher, v string) bool {
	for _, m := range ms {
		if !m.Matches(v) {
			return false
		}
	}
	return true
}

// MatchesRequest reports whether a series exported for the plan's Selector
// also matches the request's own matchers.
func (p *Plan) MatchesRequest(l labels.Labels) bool {
	if p.Selector == "" {
		return true
	}
	for _, m := range p.matchers {
		if !m.Matches(l.Get(m.Name)) {
			return false
		}
	}
	return true
}

// HistogramOf returns the labels of the native histogram a vmrange bucket
// series belongs to, if the plan selects it and its layout is converted.
func (p *Plan) HistogramOf(l labels.Labels) (labels.Labels, bool) {
	base, kind := splitName(l.Get(labels.MetricName))
	if kind != compBucket {
		return labels.EmptyLabels(), false
	}
	if _, ok := p.Bases[base]; !ok {
		return labels.EmptyLabels(), false
	}
	vr := l.Get(LabelVMRange)
	if vr == "" || parseVMRange(vr, p.Layouts).kind == kindUnsupported {
		return labels.EmptyLabels(), false
	}
	b := labels.NewBuilder(l)
	b.Set(labels.MetricName, base)
	b.Del(LabelVMRange)
	return b.Labels(), true
}

// Metrics counts conversions, by path (store or shipper).
type Metrics struct {
	series  *prometheus.CounterVec
	samples *prometheus.CounterVec
}

// NewMetrics registers the conversion metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	m := &Metrics{
		series: f.NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_native_histogram_series_total",
			Help: "Native histograms rebuilt from vmrange buckets, per series and block window, by path (store or shipper) and result (converted, skipped, collision).",
		}, []string{"path", "result"}),
		samples: f.NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_native_histogram_samples_total",
			Help: "Native histogram samples rebuilt from vmrange buckets, by path and result (converted, skipped).",
		}, []string{"path", "result"}),
	}
	// Export zeros from the start, so increase() sees the first conversions.
	for _, path := range []string{"store", "shipper"} {
		m.Observe(path, Stats{})
	}
	return m
}

// Observe adds an Assembler's stats.
func (m *Metrics) Observe(path string, s Stats) {
	if m == nil {
		return
	}
	m.series.WithLabelValues(path, "converted").Add(float64(s.Series))
	m.series.WithLabelValues(path, "skipped").Add(float64(s.SkippedSeries))
	m.series.WithLabelValues(path, "collision").Add(float64(s.Collisions))
	m.samples.WithLabelValues(path, "converted").Add(float64(s.Samples))
	m.samples.WithLabelValues(path, "skipped").Add(float64(s.SkippedSamples))
}
