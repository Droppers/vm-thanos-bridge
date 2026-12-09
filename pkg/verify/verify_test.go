package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/promql/parser"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/pkg/store"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// fakeVM serves a fixed set of series over the VictoriaMetrics endpoints the
// bridge uses (exact time-range semantics for series and labels).
type fakeVM struct {
	series []fakeSeries
	bad    atomic.Int32 // the next exports return wrong values (transient differences)
}

type fakeSeries struct {
	lset labels.Labels
	ts   []int64
	vs   []float64
}

func (f *fakeVM) clone() *fakeVM {
	out := &fakeVM{}
	for _, s := range f.series {
		out.series = append(out.series, fakeSeries{s.lset, append([]int64(nil), s.ts...), append([]float64(nil), s.vs...)})
	}
	return out
}

func newFakeVM(now int64) *fakeVM {
	f := &fakeVM{}
	add := func(lset labels.Labels, step int64, gapEvery int) {
		s := fakeSeries{lset: lset}
		i := 0
		for t := now - 31*3_600_000 + int64(len(f.series))*1_234; t < now; t += step {
			i++
			if gapEvery > 0 && i%gapEvery < 3 { // scrape gaps
				continue
			}
			v := float64(i) * 1.5
			if gapEvery > 0 && i%gapEvery == 3 {
				v = math.Float64frombits(value.StaleNaN)
			}
			s.ts, s.vs = append(s.ts, t), append(s.vs, v)
		}
		f.series = append(f.series, s)
	}
	for _, job := range []string{"api", "web"} {
		for _, code := range []string{"200", "500", "5xx"} {
			for _, path := range []string{"/a", "/b.c", "/x|y", `q"uote`} {
				add(labels.FromStrings("__name__", "http_requests_total", "job", job, "code", code, "path", path), 30_000, 0)
			}
		}
		add(labels.FromStrings("__name__", "up", "job", job, "instance", "10.0.0.1:80"), 30_000, 97)
		add(labels.FromStrings("__name__", "up", "job", job, "instance", "10.0.0.2:80", "zone", "ünï"), 15_000, 0)
	}
	for cpu := range 4 {
		for _, mode := range []string{"idle", "user"} {
			add(labels.FromStrings("__name__", "node_cpu_seconds_total", "cpu", strconv.Itoa(cpu), "mode", mode), 30_000, 211)
		}
	}
	add(labels.FromStrings("__name__", "Mixed_Case_metric", "a", "1"), 60_000, 0)
	return f
}

func parseMs(s string) int64 {
	f, _ := strconv.ParseFloat(s, 64)
	return int64(math.Round(f * 1000))
}

// selected returns the series matching any selector, restricted to [start, end].
func (f *fakeVM) selected(r *http.Request) ([]fakeSeries, error) {
	start, end := parseMs(r.Form.Get("start")), parseMs(r.Form.Get("end"))
	var mss [][]*labels.Matcher
	for _, sel := range r.Form["match[]"] {
		ms, err := parser.ParseMetricSelector(sel)
		if err != nil {
			return nil, err
		}
		mss = append(mss, ms)
	}
	var out []fakeSeries
	for _, s := range f.series {
		ok := len(mss) == 0
		for _, ms := range mss {
			all := true
			for _, m := range ms {
				all = all && m.Matches(s.lset.Get(m.Name))
			}
			ok = ok || all
		}
		if !ok {
			continue
		}
		in := fakeSeries{lset: s.lset}
		for i, t := range s.ts {
			if t >= start && t <= end {
				in.ts, in.vs = append(in.ts, t), append(in.vs, s.vs[i])
			}
		}
		if len(in.ts) > 0 {
			out = append(out, in)
		}
	}
	return out, nil
}

func (f *fakeVM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	sel, err := f.selected(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	limit, _ := strconv.Atoi(r.Form.Get("limit"))
	list := func(vals []string) {
		sort.Strings(vals)
		out := vals[:0]
		for i, v := range vals {
			if i == 0 || v != vals[i-1] {
				out = append(out, v)
			}
		}
		if limit > 0 && len(out) > limit {
			out = out[:limit]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": out})
	}
	switch {
	case r.URL.Path == "/api/v1/export":
		wrong := f.bad.Add(-1) >= 0
		for i := len(sel) - 1; i >= 0; i-- { // VictoriaMetrics' order is not sorted
			s := sel[i]
			if wrong {
				s.vs = append([]float64(nil), s.vs...)
				for j := range s.vs {
					s.vs[j] += 1000
				}
			}
			var vs []string
			for _, v := range s.vs {
				if math.Float64bits(v) == value.StaleNaN {
					vs = append(vs, "null")
				} else {
					vs = append(vs, strconv.FormatFloat(v, 'g', -1, 64))
				}
			}
			ts := make([]string, len(s.ts))
			for i, t := range s.ts {
				ts[i] = strconv.FormatInt(t, 10)
			}
			m, _ := json.Marshal(s.lset.Map())
			fmt.Fprintf(w, `{"metric":%s,"values":[%s],"timestamps":[%s]}`+"\n", m, strings.Join(vs, ","), strings.Join(ts, ","))
		}
	case r.URL.Path == "/api/v1/series":
		var data []map[string]string
		for _, s := range sel {
			data = append(data, s.lset.Map())
		}
		if limit > 0 && len(data) > limit {
			data = data[:limit]
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": data})
	case r.URL.Path == "/api/v1/labels":
		var names []string
		for _, s := range sel {
			s.lset.Range(func(l labels.Label) { names = append(names, l.Name) })
		}
		list(names)
	case strings.HasPrefix(r.URL.Path, "/api/v1/label/"):
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/label/"), "/values")
		var vals []string
		for _, s := range sel {
			if v := s.lset.Get(name); v != "" {
				vals = append(vals, v)
			}
		}
		list(vals)
	default:
		http.NotFound(w, r)
	}
}

var ext = labels.FromStrings("prometheus_replica", "vm-0")

// serve runs the bridge's StoreAPI for a fake VM in-process.
func serve(t *testing.T, f *fakeVM, chunkWindow int64, inBucket func(int64) bool) *grpc.ClientConn {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	vmc, err := vm.New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	st := store.New(vmc, store.Options{ExternalLabels: ext, Retention: 48 * time.Hour, ChunkWindow: chunkWindow, InBucket: inBucket,
		TmpDir: t.TempDir(), CoalesceWait: 20 * time.Millisecond}, log.NewNopLogger(), prometheus.NewRegistry())
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	thanospb.RegisterStoreServer(gs, st)
	thanospb.RegisterInfoServer(gs, st)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

const w2h = int64(2 * time.Hour / time.Millisecond)

// newFuzzer compares a bridge over ref (the "reference") with a bridge over cand.
func newFuzzer(t *testing.T, ref, cand *fakeVM, candWindow int64, seed int64) (*Fuzzer, *prometheus.Registry) {
	return newFuzzerOpts(t, ref, cand, candWindow, FuzzOptions{Seed: seed, RecheckDelay: -1})
}

func newFuzzerOpts(t *testing.T, ref, cand *fakeVM, candWindow int64, opts FuzzOptions) (*Fuzzer, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	var fz *Fuzzer
	inBucket := func(ws int64) bool { return fz.InBucket(ws) }
	rc := serve(t, ref, w2h, inBucket)
	cc := serve(t, cand, candWindow, inBucket)
	fz = NewFuzzer(thanospb.NewStoreClient(rc), thanospb.NewInfoClient(rc), thanospb.NewStoreClient(cc),
		FuzzOptions{ExternalLabels: ext, MaxAge: 30 * time.Hour, Seed: opts.Seed, MaxSeries: 40, RecheckDelay: opts.RecheckDelay}, log.NewNopLogger(), reg)
	if err := fz.RefreshCoverage(context.Background()); err != nil {
		t.Fatal(err)
	}
	return fz, reg
}

func TestFuzzSelfComparisonHasNoMismatches(t *testing.T) {
	f := newFakeVM(time.Now().UnixMilli())
	fz, reg := newFuzzer(t, f, f, w2h, 42)
	for range 300 {
		if rep := fz.Case(context.Background()); rep != nil && (rep.RefError != "" || !rep.Result.OK()) {
			t.Fatalf("unexpected mismatch: %s\n%+v (reference error %q)", rep.Request, rep.Result, rep.RefError)
		}
	}
	for _, api := range []string{"series", "series_sharded", "series_skip_chunks", "label_names", "label_values"} {
		if n := testutil.ToFloat64(fz.m.cases.WithLabelValues(api, "ok")); n == 0 {
			t.Errorf("no successful %s cases", api)
		}
	}
	if n := testutil.ToFloat64(fz.m.samples); n < 10_000 {
		t.Errorf("only %v samples compared", n)
	}
	if n, _ := testutil.GatherAndCount(reg, "vmverify_fuzz_mismatches_total"); n != 0 {
		t.Errorf("%d mismatch series in metrics", n)
	}
}

func TestFuzzDetectsDifferences(t *testing.T) {
	now := time.Now().UnixMilli()
	ref := newFakeVM(now)
	cand := ref.clone()
	// up{job="api",instance="10.0.0.1:80"}: one value changed, one sample added.
	var s *fakeSeries
	for i := range cand.series {
		if l := cand.series[i].lset; l.Get("__name__") == "up" && l.Get("job") == "api" && l.Get("instance") == "10.0.0.1:80" {
			s = &cand.series[i]
		}
	}
	for i := range s.ts {
		if i%400 == 200 {
			s.vs[i]++
		}
	}
	s.ts = append(s.ts, s.ts[len(s.ts)-1]+1)
	s.vs = append(s.vs, 1)
	// A series missing in the bridge.
	cand.series = append(cand.series[:3], cand.series[4:]...)

	fz, _ := newFuzzer(t, ref, cand, w2h, 7)
	found := map[string]bool{}
	for range 400 {
		if rep := fz.Case(context.Background()); rep != nil && rep.Result != nil {
			for k := range rep.Result.Mismatches {
				found[k] = true
			}
		}
	}
	for _, k := range []string{KindValueDiffers, KindMissingInBridge} {
		if !found[k] {
			t.Errorf("%s not detected (found %v)", k, found)
		}
	}
	// The extra sample is 1ms after the last one: only ranges reaching the end see it.
	t.Logf("found: %v", found)
}

func TestFuzzDetectsChunksNotCutPerWindow(t *testing.T) {
	f := newFakeVM(time.Now().UnixMilli())
	fz, _ := newFuzzer(t, f, f, 0, 3) // the candidate does not cut chunks per block window
	found := map[string]int{}
	for range 150 {
		if rep := fz.Case(context.Background()); rep != nil && rep.Result != nil {
			for k, v := range rep.Result.Mismatches {
				found[k] += v
			}
		}
	}
	if found[KindChunksBounds] == 0 {
		t.Fatalf("%s not detected: %v", KindChunksBounds, found)
	}
	for k := range found {
		if k != KindChunksBounds {
			t.Errorf("unexpected mismatch kind %s (samples must still match)", k)
		}
	}
}

func TestCompareSamples(t *testing.T) {
	f := func(v float64) uint64 { return math.Float64bits(v) }
	a := []sample{{1, f(1)}, {2, f(2)}, {3, f(3)}, {5, f(5)}}
	b := []sample{{1, f(1)}, {2, f(9)}, {4, f(4)}, {5, f(5)}, {6, f(6)}}
	if d := compareSamples(a, b); d.storeOnly != 1 || d.bridgeOnly != 2 || d.differs != 1 || d.first == "" {
		t.Fatalf("%+v", d)
	}
	// 1 ULP apart (VictoriaMetrics' decimal rounding) is counted separately.
	x := math.Float64bits(7.298410401)
	if d := compareSamples([]sample{{1, x}, {2, x}}, []sample{{1, x - 1}, {2, x + 1}}); d.differs != 0 || d.ulp != 2 {
		t.Fatalf("ulp: %+v", d)
	}
	// Values far below their storage block's magnitude lose digits in VictoriaMetrics.
	p, q := math.Float64bits(-4.880173e-17), math.Float64bits(-4.88e-17)
	if d := compareSamples([]sample{{1, p}, {2, math.Float64bits(1)}}, []sample{{1, q}, {2, math.Float64bits(1.001)}}); d.precision != 1 || d.differs != 1 {
		t.Fatalf("precision: %+v", d)
	}
	if u := ulpDistance(math.Float64bits(1), math.Float64bits(-1)); u != math.MaxUint64 {
		t.Fatalf("sign: %d", u)
	}
	ss, c := normalize([]sample{{3, 1}, {1, 1}, {3, 1}, {2, 2}, {2, 3}})
	if len(ss) != 3 || c != 1 {
		t.Fatalf("normalize: %v conflicts %d", ss, c)
	}
}

func TestCompareStrings(t *testing.T) {
	if r := compareStrings([]string{"a", "b"}, []string{"a", "b", "c"}, 0); !r.OK() || r.Info[InfoExtraLabels] != 1 {
		t.Fatalf("superset must be ok: %+v", r)
	}
	if r := compareStrings([]string{"a", "b"}, []string{"a"}, 0); r.Mismatches[KindMissingInBridge] != 1 {
		t.Fatalf("missing value not detected: %+v", r)
	}
	if r := compareStrings(nil, []string{"b", "a"}, 0); r.Mismatches[KindUnsorted] != 1 {
		t.Fatalf("unsorted not detected: %+v", r)
	}
	if r := compareStrings([]string{"a", "b", "c"}, []string{"a"}, 2); r.Mismatches[KindLimit] != 1 {
		t.Fatalf("short limited result not detected: %+v", r)
	}
}

func TestParseQueriesAndComparePoints(t *testing.T) {
	qs, err := ParseQueries(strings.NewReader("# header\n# tol=0\nup\n\nrate(x[5m])\n# tol=0.1\nsum(y)\n"), 0.02)
	if err != nil {
		t.Fatal(err)
	}
	if len(qs) != 3 || qs[0].Tol != 0 || qs[1].Tol != 0.02 || qs[2].Tol != 0.1 {
		t.Fatalf("parsed %+v", qs)
	}
	k := seriesKey(map[string]string{"job": "a"})
	a := matrix{k: {1000: "1", 2000: "2"}}
	b := matrix{k: {1000: "1", 2000: "2.01"}}
	if r := comparePoints(a, b, -1, 0); r.BadPoints != 1 {
		t.Fatalf("exact: %+v", r)
	}
	if r := comparePoints(a, b, 0.01, 1e-9); r.BadPoints != 0 || r.MaxRelDiff == 0 {
		t.Fatalf("tolerance: %+v", r)
	}
	b[seriesKey(map[string]string{"job": "b"})] = map[int64]string{1000: "1"}
	if r := comparePoints(a, b, 0.01, 1e-9); r.OnlyThere != 1 || r.BadPoints != 1 {
		t.Fatalf("extra series: %+v", r)
	}
	d := dropLabels(matrix{seriesKey(map[string]string{"job": "a", "prometheus_replica": "x"}): {1000: "1"}}, []string{"prometheus_replica"})
	if _, ok := d[k]; !ok {
		t.Fatalf("dropLabels: %v", d)
	}
}

func TestQueryChecks(t *testing.T) {
	// Query returns a deduplicated (1.0) or raw (two replicas) result; the frontend
	// must be compared without dedup, the reference with dedup and a tolerance.
	resp := func(w http.ResponseWriter, series ...string) {
		fmt.Fprintf(w, `{"status":"success","warnings":["PromQL info: ignored annotation"],"data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
	}
	ser := func(replica, v string) string {
		return fmt.Sprintf(`{"metric":{"job":"a","prometheus_replica":%q},"values":[[1000,%q],[1060,%q]]}`, replica, v, v)
	}
	var frontendDedup []string
	query := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("dedup") == "false" {
			resp(w, ser("vm-0", "1"), ser("vm-1", "1.5"))
			return
		}
		resp(w, `{"metric":{"job":"a"},"values":[[1000,"1"],[1060,"1"]]}`)
	}))
	defer query.Close()
	frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		frontendDedup = append(frontendDedup, r.Form.Get("dedup"))
		resp(w, ser("vm-0", "1"), ser("vm-1", "1.5"))
	}))
	defer frontend.Close()
	var baselineQuery string
	reference := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if r.Form.Get("dedup") == "false" { // baseline: both replicas, one 10% off
			baselineQuery = r.Form.Get("query")
			resp(w, `{"metric":{"job":"a","prometheus_replica":"deduped"},"values":[[1000,"5"]]}`, // compactor: ignored
				`{"metric":{"job":"a","prometheus_replica":"p-0"},"values":[[1000,"1"],[1060,"1"],[1120,"1"]]}`,
				`{"metric":{"job":"a","prometheus_replica":"p-1"},"values":[[1000,"1.1"],[1060,"1"]]}`)
			return
		}
		resp(w, `{"metric":{"job":"a","prometheus":"x"},"values":[[1000,"1.01"],[1060,"1.01"]]}`)
	}))
	defer reference.Close()
	qc := NewQueryChecker(QueryOptions{QueryURL: query.URL, FrontendURL: frontend.URL, ReferenceURL: reference.URL,
		Queries: []Query{{Expr: "sum by (job) (up)", Tol: 0.02}}, Step: time.Minute, DropLabels: []string{"prometheus_replica", "prometheus"}},
		log.NewNopLogger(), prometheus.NewRegistry())
	res := qc.Round(context.Background(), time.UnixMilli(1_000_000))
	if len(res) != 1 || res[0].Frontend == nil || res[0].Reference == nil {
		t.Fatalf("results: %+v", res)
	}
	if f := res[0].Frontend; f.Error != "" || f.BadPoints != 0 || f.Points != 4 {
		t.Errorf("frontend: %+v", f)
	}
	if r := res[0].Reference; r.Error != "" || r.BadPoints != 0 || r.Points != 2 || r.MaxRelDiff == 0 {
		t.Errorf("reference: %+v", r)
	}
	if b := res[0].Baseline; b == nil || b.Error != "" || b.Points != 2 || b.BadPoints != 1 {
		t.Errorf("baseline: %+v", b)
	}
	if baselineQuery != "sum by (job, prometheus_replica) (up)" {
		t.Errorf("baseline query %q", baselineQuery)
	}
	if len(frontendDedup) != 1 || frontendDedup[0] != "false" {
		t.Errorf("frontend must be queried with dedup=false, got %v", frontendDedup)
	}
}

func TestSplitRangesLikeQueryFrontend(t *testing.T) {
	const h = int64(3_600_000)
	// 13:25..19:25 with a 4h split at 16:00: [13:25, 15:59], [16:00, 19:25].
	got := splitRanges(13*h+25*60_000, 19*h+25*60_000, 60_000, 4*h)
	want := [][2]int64{{13*h + 25*60_000, 16*h - 60_000}, {16 * h, 19*h + 25*60_000}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := splitRanges(0, 10*h, 60_000, 0); len(got) != 1 {
		t.Fatalf("no split: %v", got)
	}
	// Steps not dividing the interval keep the points of the unsplit query.
	got = splitRanges(1000, 9*h, 7*60_000, 4*h)
	for i := 1; i < len(got); i++ {
		if (got[i][0]-1000)%(7*60_000) != 0 || got[i][0] != got[i-1][1]+7*60_000 {
			t.Fatalf("misaligned split %v", got)
		}
	}
}

func TestGroupByReplica(t *testing.T) {
	for in, want := range map[string]string{
		"sum(up)":                                "sum by (prometheus_replica) (up)",
		"count by (job) (max_over_time(up[5m]))": "count by (job, prometheus_replica) (max_over_time(up[5m]))",
		"histogram_quantile(0.99, sum by (le, verb) (rate(x[5m])))": "histogram_quantile(0.99, sum by (le, verb, prometheus_replica) (rate(x[5m])))",
		"sum without (pod) (x)":                  "sum without (pod) (x)",
		"avg_over_time(x[15m])":                  "avg_over_time(x[15m])",
		"sum by (a) (x) / on (a) sum by (a) (y)": "sum by (a, prometheus_replica) (x) / on (a, prometheus_replica) sum by (a, prometheus_replica) (y)",
	} {
		got, err := groupByReplica(in, "prometheus_replica")
		if err != nil || got != want {
			t.Errorf("%s: got %q (%v), want %q", in, got, err, want)
		}
	}
}

func TestRecheckTellsTransientFromPersistent(t *testing.T) {
	ref := newFakeVM(time.Now().UnixMilli())
	cand := ref.clone()
	fz, _ := newFuzzerOpts(t, ref, cand, w2h, FuzzOptions{Seed: 5, RecheckDelay: 10 * time.Millisecond})
	// Transient: the candidate's next export is wrong, the recheck's is right.
	var transient *Report
	for i := 0; i < 200 && transient == nil; i++ {
		cand.bad.Store(1)
		if rep := fz.Case(context.Background()); rep != nil && rep.Result != nil && !rep.Result.OK() {
			transient = rep
		}
	}
	cand.bad.Store(0)
	if transient == nil || !transient.Transient || transient.Recheck == nil || !transient.Recheck.OK() {
		t.Fatalf("transient difference not recognised: %+v", transient)
	}
	if n := testutil.ToFloat64(fz.m.cases.WithLabelValues(transient.API, "mismatch_transient")); n == 0 {
		t.Error("mismatch_transient not counted")
	}
	// Persistent: every export is wrong.
	cand.bad.Store(1 << 30)
	var persistent *Report
	for i := 0; i < 200 && persistent == nil; i++ {
		if rep := fz.Case(context.Background()); rep != nil && rep.Result != nil && !rep.Result.OK() {
			persistent = rep
		}
	}
	if persistent == nil || persistent.Transient || persistent.Recheck == nil || persistent.Recheck.OK() {
		t.Fatalf("persistent difference not recognised: %+v", persistent)
	}
	// Replay reproduces it (still wrong), and is clean once the data is right.
	if res, err := fz.Replay(context.Background(), *persistent); err != nil || res.OK() {
		t.Fatalf("replay of a persistent difference: %v %+v", err, res)
	}
	cand.bad.Store(0)
	if res, err := fz.Replay(context.Background(), *persistent); err != nil || !res.OK() {
		t.Fatalf("replay with correct data: %v %+v", err, res)
	}
}

func TestCompareLimited(t *testing.T) {
	mk := func(keys ...string) *seriesSet {
		s := &seriesSet{series: map[string]*decodedSeries{}}
		for _, k := range keys {
			s.order = append(s.order, k)
			s.series[k] = &decodedSeries{samples: []sample{{1, math.Float64bits(1)}, {2, math.Float64bits(2)}}, chunks: map[chunkRef][]byte{}}
		}
		return s
	}
	full := mk("a", "b", "c", "d", "e")
	if r := compareLimited(full, mk("a", "b", "c"), false, 3); !r.OK() || r.Info[InfoLimitOther] != 2 || r.Series != 3 {
		t.Fatalf("subset: %+v", r)
	}
	if r := compareLimited(full, mk("a", "b"), false, 3); r.Mismatches[KindLimit] != 1 {
		t.Fatalf("too few: %+v", r)
	}
	if r := compareLimited(full, mk("a", "b", "x"), false, 3); r.Mismatches[KindExtraInBridge] != 1 {
		t.Fatalf("series not in the reference: %+v", r)
	}
	if r := compareLimited(mk("a", "b"), mk("a", "b"), false, 3); !r.OK() {
		t.Fatalf("fewer available than the limit: %+v", r)
	}
	c := mk("a", "b", "c")
	c.series["b"].samples[1].v = math.Float64bits(5)
	if r := compareLimited(full, c, false, 3); r.Mismatches[KindValueDiffers] != 1 {
		t.Fatalf("different data: %+v", r)
	}
}
