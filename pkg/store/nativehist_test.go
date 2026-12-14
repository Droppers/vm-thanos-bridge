package store

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/nativehist"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// selVM is a fake VictoriaMetrics that evaluates real selectors (match[]) for
// the export, series and label APIs.
type selVM struct {
	series []selSeries
}

type selSeries struct {
	l  labels.Labels
	ts []int64
	vs []float64
}

func (f *selVM) add(l labels.Labels, t int64, v float64) {
	for i := range f.series {
		if labels.Equal(f.series[i].l, l) {
			f.series[i].ts = append(f.series[i].ts, t)
			f.series[i].vs = append(f.series[i].vs, v)
			return
		}
	}
	f.series = append(f.series, selSeries{l, []int64{t}, []float64{v}})
}

func (f *selVM) handler(t *testing.T) http.HandlerFunc {
	p := parser.NewParser(parser.Options{})
	return func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		var sels [][]*labels.Matcher
		for _, s := range r.Form["match[]"] {
			ms, err := p.ParseMetricSelector(s)
			if err != nil {
				t.Errorf("bad selector %q: %v", s, err)
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			sels = append(sels, ms)
		}
		sec := func(k string, def float64) int64 {
			if v, err := strconv.ParseFloat(r.Form.Get(k), 64); err == nil {
				return int64(math.Round(v * 1000))
			}
			return int64(def)
		}
		start, end := sec("start", 0), sec("end", math.MaxInt64)
		var matched []selSeries
		for _, s := range f.series {
			ok := len(sels) == 0
			for _, ms := range sels {
				all := true
				for _, m := range ms {
					all = all && m.Matches(s.l.Get(m.Name))
				}
				ok = ok || all
			}
			lo, _ := slices.BinarySearch(s.ts, start)
			hi, found := slices.BinarySearch(s.ts, end)
			if found {
				hi++
			}
			if ok && lo < hi {
				matched = append(matched, selSeries{s.l, s.ts[lo:hi], s.vs[lo:hi]})
			}
		}
		strs := func(fn func(selSeries) []string) {
			set := map[string]bool{}
			for _, s := range matched {
				for _, v := range fn(s) {
					set[v] = true
				}
			}
			out := []string{}
			for v := range set {
				out = append(out, v)
			}
			slices.Sort(out)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": out})
		}
		switch {
		case r.URL.Path == "/api/v1/export":
			for i := len(matched) - 1; i >= 0; i-- { // unsorted, like VictoriaMetrics
				s := matched[i]
				m := map[string]string{}
				s.l.Range(func(l labels.Label) { m[l.Name] = l.Value })
				b, _ := json.Marshal(map[string]any{"metric": m, "values": s.vs, "timestamps": s.ts})
				_, _ = w.Write(append(b, '\n'))
			}
		case r.URL.Path == "/api/v1/series":
			out := []map[string]string{}
			for _, s := range matched {
				out = append(out, s.l.Map())
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": out})
		case r.URL.Path == "/api/v1/labels":
			strs(func(s selSeries) []string {
				var n []string
				s.l.Range(func(l labels.Label) { n = append(n, l.Name) })
				return n
			})
		case strings.HasPrefix(r.URL.Path, "/api/v1/label/") && strings.HasSuffix(r.URL.Path, "/values"):
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/label/"), "/values")
			strs(func(s selSeries) []string {
				if v := s.l.Get(name); v != "" {
					return []string{v}
				}
				return nil
			})
		default:
			http.NotFound(w, r) // no native export: the JSON export is used
		}
	}
}

func expRange(schema, idx int) string {
	base := math.Pow(2, math.Pow(2, -float64(schema)))
	upper := math.Pow(base, float64(idx))
	return strconv.FormatFloat(upper/base, 'e', 3, 64) + "..." + strconv.FormatFloat(upper, 'e', 3, 64)
}

// histogramVM holds, per 30s from start to end: an exponential native
// histogram split by VictoriaMetrics (rpc), a VictoriaMetrics histogram
// (vm_q), a classic histogram (cls) and a plain series (up).
func histogramVM(start, end int64) (*selVM, map[int64]float64) {
	f := &selVM{}
	counts := map[int64]float64{}
	vmRanges := []string{"8.799e-01...1.000e+00", "1.000e+00...1.136e+00", "1.136e+00...1.292e+00"}
	for t, i := start, 0; t < end; t, i = t+30_000, i+1 {
		total := 0.0
		for k := range 5 {
			c := float64((i + 1) * (k + 1))
			total += c
			f.add(labels.FromStrings("__name__", "rpc_bucket", "job", "a", "vmrange", expRange(2, k)), t, c)
		}
		counts[t] = total
		f.add(labels.FromStrings("__name__", "rpc_count", "job", "a"), t, total)
		f.add(labels.FromStrings("__name__", "rpc_sum", "job", "a"), t, total*0.25)
		vmTotal := 0.0
		for k, vr := range vmRanges {
			c := float64(i/(k+1) + 1)
			vmTotal += c
			f.add(labels.FromStrings("__name__", "vm_q_bucket", "job", "a", "vmrange", vr), t, c)
		}
		f.add(labels.FromStrings("__name__", "vm_q_count", "job", "a"), t, vmTotal)
		f.add(labels.FromStrings("__name__", "vm_q_sum", "job", "a"), t, vmTotal)
		for _, le := range []string{"1", "+Inf"} {
			f.add(labels.FromStrings("__name__", "cls_bucket", "job", "a", "le", le), t, float64(i))
		}
		f.add(labels.FromStrings("__name__", "cls_count", "job", "a"), t, float64(i))
		f.add(labels.FromStrings("__name__", "cls_sum", "job", "a"), t, float64(i))
		f.add(labels.FromStrings("__name__", "up", "job", "a"), t, 1)
	}
	return f, counts
}

func setupHistograms(t *testing.T, f *selVM, mods ...func(*Options)) (thanospb.StoreClient, *vm.Client) {
	t.Helper()
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	c, err := vm.New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"), Retention: 48 * time.Hour, TmpDir: t.TempDir(),
		CoalesceWait: 10 * time.Millisecond, ExportFormat: vm.FormatJSON, NativeHistograms: nativehist.Exponential | nativehist.VictoriaMetrics,
		HistogramMetrics: nativehist.NewMetrics(prometheus.NewRegistry())}
	for _, m := range mods {
		m(&opts)
	}
	st := New(c, opts, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	thanospb.RegisterStoreServer(gs, st)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return thanospb.NewStoreClient(conn), c
}

func seriesNames(ss []*thanospb.Series) []string {
	var out []string
	for _, s := range ss {
		out = append(out, lstr(s))
	}
	return out
}

func TestNativeHistograms(t *testing.T) {
	now := time.Now().UnixMilli()
	start := now - 3*3600_000
	f, counts := histogramVM(start, now)
	client, _ := setupHistograms(t, f)
	ctx := context.Background()
	series := func(skip bool, ms ...*thanospb.LabelMatcher) []*thanospb.Series {
		t.Helper()
		stream, err := client.Series(ctx, &thanospb.SeriesRequest{MinTime: start, MaxTime: now, Matchers: ms, SkipChunks: skip})
		if err != nil {
			t.Fatal(err)
		}
		out, _ := recv(t, stream)
		return out
	}
	re := func(name, v string) *thanospb.LabelMatcher {
		return &thanospb.LabelMatcher{Type: thanospb.LabelMatcher_RE, Name: name, Value: v}
	}

	// The native histogram: one series with every sample, in histogram chunks.
	got := series(false, eq("__name__", "rpc"))
	if names := seriesNames(got); !slices.Equal(names, []string{`{__name__="rpc", job="a", prometheus_replica="vm-0"}`}) {
		t.Fatalf("got %v", names)
	}
	n := 0
	for _, c := range got[0].GetChunks() {
		if c.GetRaw().GetType() != thanospb.Chunk_HISTOGRAM {
			t.Fatalf("chunk type %v", c.GetRaw().GetType())
		}
		ch, err := chunkenc.FromData(chunkenc.EncHistogram, c.GetRaw().GetData())
		if err != nil {
			t.Fatal(err)
		}
		it := ch.Iterator(nil)
		for it.Next() == chunkenc.ValHistogram {
			ts, h := it.AtHistogram(nil)
			if float64(h.Count) != counts[ts] || h.Schema != 2 || h.Sum != counts[ts]*0.25 {
				t.Fatalf("t=%d: %s, want count %v", ts, h, counts[ts])
			}
			n++
		}
	}
	if n != len(counts) {
		t.Fatalf("got %d samples, want %d", n, len(counts))
	}

	for _, tc := range []struct {
		ms   []*thanospb.LabelMatcher
		want []string // names of the series returned
	}{
		{[]*thanospb.LabelMatcher{eq("__name__", "rpc_bucket")}, slices.Repeat([]string{"rpc_bucket"}, 5)},
		{[]*thanospb.LabelMatcher{re("__name__", "rpc|vm_q|cls")}, []string{"rpc", "vm_q"}},
		{[]*thanospb.LabelMatcher{eq("__name__", "rpc"), eq("vmrange", expRange(2, 1))}, nil},
		{[]*thanospb.LabelMatcher{eq("__name__", "cls")}, nil},
		{[]*thanospb.LabelMatcher{eq("job", "a")}, []string{"cls_bucket", "cls_bucket", "cls_count", "cls_sum", "rpc",
			"rpc_bucket", "rpc_bucket", "rpc_bucket", "rpc_bucket", "rpc_bucket", "rpc_count", "rpc_sum", "up",
			"vm_q", "vm_q_bucket", "vm_q_bucket", "vm_q_bucket", "vm_q_count", "vm_q_sum"}},
	} {
		for _, skip := range []bool{false, true} {
			var names []string
			for _, s := range series(skip, tc.ms...) {
				for _, l := range s.GetLabels() {
					if l.GetName() == "__name__" {
						names = append(names, l.GetValue())
					}
				}
			}
			if !slices.Equal(names, tc.want) {
				t.Errorf("%v skip_chunks=%v: got %v, want %v", tc.ms, skip, names, tc.want)
			}
		}
	}

	values := func(name string, ms ...*thanospb.LabelMatcher) []string {
		r, err := client.LabelValues(ctx, &thanospb.LabelValuesRequest{Label: name, Start: start, End: now, Matchers: ms})
		if err != nil {
			t.Fatal(err)
		}
		return r.GetValues()
	}
	if v := values("__name__"); !slices.Contains(v, "rpc") || !slices.Contains(v, "vm_q") || slices.Contains(v, "cls") {
		t.Errorf("__name__ values %v", v)
	}
	if v := values("job", eq("__name__", "rpc")); !slices.Equal(v, []string{"a"}) {
		t.Errorf("job values of rpc: %v", v)
	}
	if v := values("prometheus_replica", eq("__name__", "rpc")); !slices.Equal(v, []string{"vm-0"}) {
		t.Errorf("external label values of rpc: %v", v)
	}
	names, err := client.LabelNames(ctx, &thanospb.LabelNamesRequest{Start: start, End: now, Matchers: []*thanospb.LabelMatcher{eq("__name__", "rpc")}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names.GetNames(), []string{"__name__", "job", "prometheus_replica"}) {
		t.Errorf("label names of rpc: %v", names.GetNames())
	}
}

// TestNativeHistogramsDisabled: without the option nothing changes.
func TestNativeHistogramsDisabled(t *testing.T) {
	now := time.Now().UnixMilli()
	f, _ := histogramVM(now-3600_000, now)
	client, _ := setupHistograms(t, f, func(o *Options) { o.NativeHistograms = 0 })
	stream, err := client.Series(context.Background(), &thanospb.SeriesRequest{MinTime: now - 3600_000, MaxTime: now,
		Matchers: []*thanospb.LabelMatcher{{Type: thanospb.LabelMatcher_RE, Name: "__name__", Value: "rpc|vm_q"}}})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := recv(t, stream); len(got) != 0 {
		t.Fatalf("got %v", seriesNames(got))
	}
}

// TestNativeHistogramHandoff: the block of a window and the StoreAPI serve
// byte-identical histogram chunks for it, so Thanos drops one as a duplicate.
func TestNativeHistogramHandoff(t *testing.T) {
	const w = int64(2 * time.Hour / time.Millisecond)
	now := time.Now().UnixMilli()
	W := (now - 5*w/2) / w * w // a complete window "in the bucket"
	f, _ := histogramVM(W-w/2, now)
	layouts := nativehist.Exponential | nativehist.VictoriaMetrics
	client, vmc := setupHistograms(t, f, func(o *Options) {
		o.ChunkWindow = w
		o.InBucket = func(ws int64) bool { return ws == W }
	})

	st, err := blockbuilder.Build(context.Background(), slog.New(slog.DiscardHandler), blockbuilder.Options{
		Dir: t.TempDir(), ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"), NativeHistograms: layouts,
		HistogramBases: func(ctx context.Context, mint, maxt int64) (map[string]struct{}, error) {
			return nativehist.FetchBases(ctx, vmc, layouts, mint, maxt)
		},
	}, W, W+w, func(ctx context.Context, fn func(*vm.Series) error) error {
		return vmc.ExportWindow(ctx, W, W+w-1, vm.FormatJSON, fn)
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.HistogramSeries != 2 || st.HistogramSamples != 2*240 {
		t.Fatalf("block has %d histograms with %d samples, want 2 with 480", st.HistogramSeries, st.HistogramSamples)
	}
	block := blockChunks(t, st.Dir)

	// A query starting inside W: the export is extended to all of W.
	stream, err := client.Series(context.Background(), &thanospb.SeriesRequest{MinTime: W + w/2, MaxTime: now,
		Matchers: []*thanospb.LabelMatcher{{Type: thanospb.LabelMatcher_RE, Name: "__name__", Value: "rpc|vm_q"}}})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := recv(t, stream)
	if len(got) != 2 {
		t.Fatalf("got %v", seriesNames(got))
	}
	for _, s := range got {
		name := nameOf(s)
		var live [][]byte
		for _, c := range s.GetChunks() {
			if c.GetMinTime() >= W && c.GetMaxTime() < W+w {
				live = append(live, c.GetRaw().GetData())
			}
		}
		// Only chunks overlapping the query are sent; each must be in the block.
		// 240 samples: two exponential chunks, one with custom buckets.
		if want := map[string]int{"rpc": 2, "vm_q": 1}[name]; len(live) == 0 || len(block[name]) != want {
			t.Fatalf("%s: %d live chunks for the window, %d in the block (want %d)", name, len(live), len(block[name]), want)
		}
		for _, c := range live {
			if !slices.ContainsFunc(block[name], func(b []byte) bool { return bytes.Equal(b, c) }) {
				t.Errorf("%s: a live chunk of the window differs from the block's chunks", name)
			}
		}
	}
}

func nameOf(s *thanospb.Series) string {
	for _, l := range s.GetLabels() {
		if l.GetName() == "__name__" {
			return l.GetValue()
		}
	}
	return ""
}
