package vm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

func TestSelector(t *testing.T) {
	cases := []struct {
		ms   []*labels.Matcher
		want string
	}{
		{[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "up")}, `{__name__="up"}`},
		{[]*labels.Matcher{
			labels.MustNewMatcher(labels.MatchRegexp, "job", `a\.b|"c"`),
			labels.MustNewMatcher(labels.MatchNotEqual, "x", ""),
		}, `{job=~"a\\.b|\"c\"",x!=""}`},
		// Only empty-matching matchers: add __name__!="".
		{[]*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "job", ".*")}, `{job=~".*",__name__!=""}`},
		{[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "http.method", "GET")}, `{"http.method"="GET"}`},
	}
	for _, c := range cases {
		if got := Selector(c.ms); got != c.want {
			t.Errorf("Selector(%v) = %s, want %s", c.ms, got, c.want)
		}
	}
}

func TestExportDecoding(t *testing.T) {
	body := `{"metric":{"__name__":"demo","job":"j","instance":"i"},"values":[1.5,"Infinity",null,"-Infinity",2],"timestamps":[1000,2000,3000,4000,5000]}
{"metric":{"__name__":"unsorted","z":"1","a":""},"values":[3,1,2,9],"timestamps":[3000,1000,2000,2000]}
{"metric":{"__name__":"dup1"},"values":[null,3.5,1],"timestamps":[1000,1000,2000]}
{"metric":{"__name__":"dup2"},"values":[3.5,null,1],"timestamps":[1000,1000,2000]}
`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/export" {
			http.NotFound(w, r)
			return
		}
		_ = r.ParseForm()
		if r.Form.Get("start") != "1.000" || r.Form.Get("end") != "5.000" {
			t.Errorf("unexpected time range %q %q", r.Form.Get("start"), r.Form.Get("end"))
		}
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c, err := New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got []Series
	err = c.Export(context.Background(), []string{AllSeriesSelector}, 1000, 5000, func(s *Series) error {
		got = append(got, Series{Labels: s.Labels, Timestamps: append([]int64(nil), s.Timestamps...), Values: append([]float64(nil), s.Values...)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Fatalf("got %d series", len(got))
	}
	// A value and a staleness marker at the same timestamp: the value wins in either order.
	for _, s := range got[2:] {
		if len(s.Values) != 2 || s.Values[0] != 3.5 {
			t.Errorf("%s: duplicate timestamp resolved to %v", s.Labels, s.Values)
		}
	}
	if got[0].Labels.String() != `{__name__="demo", instance="i", job="j"}` {
		t.Errorf("labels not sorted: %s", got[0].Labels)
	}
	v := got[0].Values
	if v[0] != 1.5 || !math.IsInf(v[1], 1) || !value.IsStaleNaN(v[2]) || !math.IsInf(v[3], -1) || v[4] != 2 {
		t.Errorf("bad values %v", v)
	}
	// Empty label dropped, samples sorted and deduplicated (larger value wins).
	if got[1].Labels.String() != `{__name__="unsorted", z="1"}` {
		t.Errorf("labels: %s", got[1].Labels)
	}
	if len(got[1].Timestamps) != 3 || got[1].Timestamps[1] != 2000 || got[1].Values[1] != 9 {
		t.Errorf("sort/dedup failed: %v %v", got[1].Timestamps, got[1].Values)
	}
}

func TestExportWindowShardedCoversEveryNameOnce(t *testing.T) {
	names := []string{"a", "b.c", "up", "node_cpu_seconds_total", "x+y", "kube_pod_info", "z"}
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/api/v1/label/__name__/values":
			b, _ := json.Marshal(map[string]any{"status": "success", "data": names})
			_, _ = w.Write(b)
		case "/api/v1/export":
			if r.Form.Get("reduce_mem_usage") != "1" {
				t.Errorf("expected reduce_mem_usage=1")
			}
			sel := r.Form.Get("match[]")
			// Evaluate the shard selector like VM would: anchored regex on __name__.
			m := regexp.MustCompile(`^\{__name__=~"(.*)"\}$`).FindStringSubmatch(sel)
			if m == nil {
				t.Fatalf("unexpected selector %s", sel)
			}
			re := regexp.MustCompile("^(?:" + strings.ReplaceAll(m[1], `\\`, `\`) + ")$")
			for _, n := range names {
				if re.MatchString(n) {
					_, _ = io.WriteString(w, `{"metric":{"__name__":"`+n+`"},"values":[1],"timestamps":[1000]}`+"\n")
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c, _ := New(srv.URL, 0)
	for _, shards := range []int{2, 3, 16} {
		clear(seen)
		err := c.ExportWindowSharded(context.Background(), 0, 2000, shards, FormatJSON, func(s *Series) error {
			seen[s.Labels.Get("__name__")]++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			if seen[n] != 1 {
				t.Fatalf("shards=%d: %q exported %d times", shards, n, seen[n])
			}
		}
	}
}

func TestFormatTime(t *testing.T) {
	for ms, want := range map[int64]string{0: "0.000", 1500: "1.500", -1: "-0.001", -1500: "-1.500", -1000: "-1.000", 1796659155123: "1796659155.123"} {
		if got := FormatTime(ms); got != want {
			t.Errorf("FormatTime(%d) = %q, want %q", ms, got, want)
		}
	}
	if got := FormatTime(math.MinInt64); got != "-9223372036854775.808" {
		t.Errorf("FormatTime(MinInt64) = %q", got)
	}
}

// An error from the callback must abort the export instead of draining the
// rest of a large response.
func TestExportStopsEarlyOnCallbackError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl := w.(http.Flusher)
		for i := 0; i < 100; i++ {
			fmt.Fprintf(w, `{"metric":{"__name__":"m%d"},"values":[1],"timestamps":[1000]}`+"\n", i)
			fl.Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
		}
	}))
	defer srv.Close()
	c, err := New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("stop")
	start := time.Now()
	err = c.Export(context.Background(), []string{`{__name__=~"m.*"}`}, 0, 2000, func(*Series) error { return stop })
	if !errors.Is(err, stop) {
		t.Fatalf("want the callback error, got %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("export kept reading after the error: %s", d)
	}
}

func TestClusterURLs(t *testing.T) {
	var paths []string
	var denied []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		paths = append(paths, r.URL.Path)
		denied = append(denied, r.Form.Get("deny_partial_response"))
		switch {
		case r.URL.Path == "/health":
			_, _ = io.WriteString(w, "OK")
		case strings.HasSuffix(r.URL.Path, "/api/v1/export"):
			_, _ = io.WriteString(w, `{"metric":{"__name__":"m"},"values":[1],"timestamps":[1000]}`+"\n")
		case strings.HasSuffix(r.URL.Path, "/api/v1/series/count"):
			_, _ = io.WriteString(w, `{"status":"success","isPartial":false,"data":[3]}`)
		default:
			_, _ = io.WriteString(w, `{"status":"success","isPartial":false,"data":[]}`)
		}
	}))
	defer srv.Close()
	c, err := New(srv.URL+"/select/0/prometheus", 0)
	if err != nil {
		t.Fatal(err)
	}
	if !c.IsCluster() {
		t.Fatal("vmselect URL not recognised")
	}
	ctx := context.Background()
	if err := c.Healthy(ctx); err != nil {
		t.Fatalf("health: %v", err)
	}
	_ = c.Export(ctx, []string{AllSeriesSelector}, 0, 1000, func(*Series) error { return nil })
	_, _ = c.SeriesLabels(ctx, []string{AllSeriesSelector}, 0, 1000, 0)
	_, _ = c.LabelNames(ctx, nil, 0, 1000, 0)
	_, _ = c.LabelValues(ctx, "job", nil, 0, 1000, 0)
	if n, err := c.SeriesCount(ctx); err != nil || n != 3 {
		t.Fatalf("series count: %d %v", n, err)
	}
	want := []string{"/health", "/select/0/prometheus/api/v1/export", "/select/0/prometheus/api/v1/series",
		"/select/0/prometheus/api/v1/labels", "/select/0/prometheus/api/v1/label/job/values", "/select/0/prometheus/api/v1/series/count"}
	if strings.Join(paths, " ") != strings.Join(want, " ") {
		t.Fatalf("paths %v, want %v", paths, want)
	}
	for i, d := range denied[1:] {
		if d != "1" {
			t.Errorf("%s without deny_partial_response=1", paths[i+1])
		}
	}
	if single, _ := New(srv.URL, 0); single.IsCluster() {
		t.Error("single-node URL taken for vmselect")
	}
}

func TestPartialResponsesAreErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/series/count") {
			_, _ = io.WriteString(w, `{"status":"success","isPartial":true,"data":[3]}`)
			return
		}
		_, _ = io.WriteString(w, `{"status":"success","isPartial":true,"data":[]}`)
	}))
	defer srv.Close()
	c, _ := New(srv.URL+"/select/0/prometheus", 0)
	ctx := context.Background()
	if _, err := c.SeriesLabels(ctx, []string{AllSeriesSelector}, 0, 1000, 0); err == nil {
		t.Error("series: partial response accepted")
	}
	if _, err := c.LabelNames(ctx, nil, 0, 1000, 0); err == nil {
		t.Error("label names: partial response accepted")
	}
	if _, err := c.LabelValues(ctx, "job", nil, 0, 1000, 0); err == nil {
		t.Error("label values: partial response accepted")
	}
	if _, err := c.SeriesCount(ctx); err == nil {
		t.Error("series count: partial response accepted")
	}
}

func TestSortDedupFastPathMatchesSort(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for range 5000 {
		var ts []int64
		var vs []float64
		x := int64(0)
		for range 1 + rng.Intn(50) {
			x += int64(rng.Intn(3)) // many duplicates
			ts = append(ts, x)
			vs = append(vs, []float64{1, 2, math.NaN(), math.Float64frombits(value.StaleNaN), -1}[rng.Intn(5)])
		}
		a := Series{Timestamps: slices.Clone(ts), Values: slices.Clone(vs)}
		b := Series{Timestamps: slices.Clone(ts), Values: slices.Clone(vs)}
		sortDedup(&a)
		sortDedupSlow(&b)
		if !slices.Equal(a.Timestamps, b.Timestamps) || len(a.Values) != len(b.Values) {
			t.Fatalf("timestamps differ: %v vs %v", a.Timestamps, b.Timestamps)
		}
		for i := range a.Values {
			if math.Float64bits(a.Values[i]) != math.Float64bits(b.Values[i]) {
				t.Fatalf("value %d differs", i)
			}
		}
	}
}
