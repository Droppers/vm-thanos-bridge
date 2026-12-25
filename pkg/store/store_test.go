package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/internal/nativetest"
	"github.com/Droppers/vm-thanos-bridge/pkg/shard"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

type fakeVM struct {
	mu          sync.Mutex
	exports     []map[string]string // form values of export calls
	series      []string            // export lines
	labelVal    string              // body for label values
	names       []string            // label names (truncated to the limit like VictoriaMetrics)
	delay       time.Duration       // per export line
	native      http.HandlerFunc    // /api/v1/export/native (nil = 404, like a proxy that doesn't allow it)
	nativeN     int                 // native export calls
	seriesLimit string              // last VM /series limit argument
}

func (f *fakeVM) exportCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.exports)
}

func (f *fakeVM) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/api/v1/export/native":
			f.mu.Lock()
			f.nativeN++
			h := f.native
			f.mu.Unlock()
			if h == nil {
				http.NotFound(w, r)
				return
			}
			h(w, r)
		case "/api/v1/export":
			f.mu.Lock()
			f.exports = append(f.exports, map[string]string{"match": r.Form.Get("match[]"), "reduce": r.Form.Get("reduce_mem_usage")})
			f.mu.Unlock()
			for _, l := range f.series {
				_, _ = io.WriteString(w, l+"\n")
				if f.delay > 0 {
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
						return
					case <-time.After(f.delay):
					}
				}
			}
		case "/api/v1/label/job/values":
			_, _ = io.WriteString(w, f.labelVal)
		case "/api/v1/series":
			f.mu.Lock()
			f.seriesLimit = r.Form.Get("limit")
			f.mu.Unlock()
			_, _ = io.WriteString(w, `{"status":"success","data":[]}`)
		case "/api/v1/labels":
			names := f.names
			if l, _ := strconv.Atoi(r.Form.Get("limit")); l > 0 && len(names) > l {
				names = names[:l]
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": names})
		default:
			http.NotFound(w, r)
		}
	}
}

func setup(t *testing.T, f *fakeVM, sortBuffer int, mods ...func(*Options)) (thanospb.StoreClient, thanospb.InfoClient) {
	t.Helper()
	vmSrv := httptest.NewServer(f.handler(t))
	t.Cleanup(vmSrv.Close)
	c, err := vm.New(vmSrv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	// The JSON export unless a test asks for native (the fake serves JSON lines).
	opts := Options{ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"), Retention: 48 * time.Hour,
		TmpDir: t.TempDir(), SortBufferBytes: sortBuffer, CoalesceWait: 20 * time.Millisecond, ExportFormat: vm.FormatJSON}
	for _, m := range mods {
		m(&opts)
	}
	st := New(c, opts, slog.New(slog.DiscardHandler), prometheus.NewRegistry())

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	thanospb.RegisterStoreServer(srv, st)
	thanospb.RegisterInfoServer(srv, st)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return thanospb.NewStoreClient(conn), thanospb.NewInfoClient(conn)
}

func line(name, job string, extra string, ts []int64) string {
	var vals, tss []string
	for i, t := range ts {
		vals = append(vals, strconv.Itoa(i))
		tss = append(tss, strconv.FormatInt(t, 10))
	}
	return fmt.Sprintf(`{"metric":{"__name__":%q,"job":%q%s},"values":[%s],"timestamps":[%s]}`, name, job, extra, strings.Join(vals, ","), strings.Join(tss, ","))
}

// recv collects all series of a Series stream, handling single and batched responses.
func recv(t *testing.T, stream thanospb.Store_SeriesClient) (out []*thanospb.Series, frames int) {
	t.Helper()
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return out, frames
		}
		if err != nil {
			t.Fatal(err)
		}
		frames++
		if b := resp.GetBatch(); b != nil {
			out = append(out, b.GetSeries()...)
		} else if s := resp.GetSeries(); s != nil {
			out = append(out, s)
		}
	}
}

func lstr(s *thanospb.Series) string {
	b := labels.NewScratchBuilder(8)
	for _, l := range s.GetLabels() {
		b.Add(l.GetName(), l.GetValue())
	}
	return b.Labels().String()
}

func eq(name, value string) *thanospb.LabelMatcher {
	return &thanospb.LabelMatcher{Type: thanospb.LabelMatcher_EQ, Name: name, Value: value}
}

func TestSeriesSortedWithExternalLabels(t *testing.T) {
	for _, buf := range []int{0, 1} { // in memory, and spilling every record
		t.Run(fmt.Sprint(buf), func(t *testing.T) {
			now := time.Now().UnixMilli()
			ts := []int64{now - 60000, now - 30000}
			f := &fakeVM{series: []string{
				line("up", "z", "", ts),
				line("up", "a", `,"prometheus_replica":"bogus"`, ts), // external label must win
			}}
			sc, ic := setup(t, f, buf)
			ctx := context.Background()

			info, err := ic.Info(ctx, &thanospb.InfoRequest{})
			if err != nil {
				t.Fatal(err)
			}
			if info.GetStore() == nil || !info.GetStore().GetSupportsSharding() || len(info.GetLabelSets()) != 1 {
				t.Fatalf("bad info: %+v", info)
			}

			stream, err := sc.Series(ctx, &thanospb.SeriesRequest{
				MinTime: now - 3600_000, MaxTime: now,
				Matchers:          []*thanospb.LabelMatcher{eq("__name__", "up"), eq("prometheus_replica", "vm-0")},
				ResponseBatchSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			got, _ := recv(t, stream)
			var names []string
			for _, s := range got {
				names = append(names, lstr(s))
				var n int
				for _, c := range s.GetChunks() {
					tts, _, err := xorchunk.Decode(c.GetRaw().GetData(), nil, nil)
					if err != nil {
						t.Fatal(err)
					}
					n += len(tts)
				}
				if n != 2 {
					t.Fatalf("%s: %d samples", lstr(s), n)
				}
			}
			want := `{__name__="up", job="a", prometheus_replica="vm-0"}` + "\n" + `{__name__="up", job="z", prometheus_replica="vm-0"}`
			if strings.Join(names, "\n") != want {
				t.Fatalf("got\n%s\nwant\n%s", strings.Join(names, "\n"), want)
			}
			if len(f.exports) != 1 || f.exports[0]["match"] != `{__name__="up"}` || f.exports[0]["reduce"] != "" {
				t.Fatalf("exact-name query should use a plain export without the external label matcher: %+v", f.exports)
			}

			// Non-matching external label: nothing, and VM is not asked.
			stream, _ = sc.Series(ctx, &thanospb.SeriesRequest{MinTime: now - 1000, MaxTime: now,
				Matchers: []*thanospb.LabelMatcher{eq("__name__", "up"), eq("prometheus_replica", "other")}})
			if got, _ := recv(t, stream); len(got) != 0 || len(f.exports) != 1 {
				t.Fatalf("expected empty stream without VM call")
			}
		})
	}
}

func TestSeriesLimitBatchingAndBroadSelectors(t *testing.T) {
	now := time.Now().UnixMilli()
	ts := []int64{now - 1000}
	f := &fakeVM{}
	for i := 0; i < 10; i++ {
		f.series = append(f.series, line(fmt.Sprintf("m%d", 9-i), "j", "", ts))
	}
	sc, _ := setup(t, f, 0)
	ctx := context.Background()

	// Broad selector (no exact __name__): reduce_mem_usage export; batch size 3 -> 4 frames; limit 7.
	stream, err := sc.Series(ctx, &thanospb.SeriesRequest{MinTime: now - 3600_000, MaxTime: now, ResponseBatchSize: 3, Limit: 7,
		Matchers: []*thanospb.LabelMatcher{{Type: thanospb.LabelMatcher_RE, Name: "job", Value: "j.*"}}})
	if err != nil {
		t.Fatal(err)
	}
	got, frames := recv(t, stream)
	if len(got) != 7 || frames != 3 {
		t.Fatalf("limit/batching: got %d series in %d frames, want 7 in 3", len(got), frames)
	}
	if lstr(got[0]) != `{__name__="m0", job="j", prometheus_replica="vm-0"}` {
		t.Fatalf("not sorted: %s", lstr(got[0]))
	}
	if f.exports[0]["reduce"] != "1" {
		t.Fatalf("broad selector should use reduce_mem_usage: %+v", f.exports[0])
	}
}

func TestLabelValues(t *testing.T) {
	f := &fakeVM{labelVal: `{"status":"success","data":["z","a"]}`}
	sc, _ := setup(t, f, 0)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	lv, err := sc.LabelValues(ctx, &thanospb.LabelValuesRequest{Label: "job", Start: now - 1000, End: now})
	if err != nil || strings.Join(lv.GetValues(), ",") != "a,z" {
		t.Fatalf("label values: %v %v", lv, err)
	}
	lv, err = sc.LabelValues(ctx, &thanospb.LabelValuesRequest{Label: "prometheus_replica", Start: now - 1000, End: now,
		Matchers: []*thanospb.LabelMatcher{eq("job", "none")}})
	if err != nil || len(lv.GetValues()) != 0 {
		t.Fatalf("empty label values: %v %v", lv, err)
	}
}

func TestLabelRequestOutcomes(t *testing.T) {
	for _, tc := range []struct {
		code   codes.Code
		result string
		log    string
	}{
		{codes.OK, "success", ""},
		{codes.Canceled, "canceled", `level=DEBUG msg="store request canceled"`},
		{codes.DeadlineExceeded, "deadline_exceeded", `level=WARN msg="store request deadline exceeded"`},
		{codes.Unavailable, "error", `level=WARN msg="store request failed"`},
	} {
		t.Run(tc.result, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.code == codes.Unavailable {
					http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
					return
				}
				_, _ = io.WriteString(w, `{"status":"success","data":["up"]}`)
			}))
			defer backend.Close()
			client, err := vm.New(backend.URL, 0)
			if err != nil {
				t.Fatal(err)
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			registry := prometheus.NewRegistry()
			st := New(client, Options{Retention: time.Hour, TmpDir: t.TempDir()}, logger, registry)
			ctx := context.Background()
			switch tc.code {
			case codes.Canceled:
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			case codes.DeadlineExceeded:
				expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
				ctx = expired
			}
			end := time.Now().UnixMilli()
			if _, err := st.LabelNames(ctx, &thanospb.LabelNamesRequest{End: end}); status.Code(err) != tc.code {
				t.Errorf("LabelNames: got %v, want %v", err, tc.code)
			}
			if _, err := st.LabelValues(ctx, &thanospb.LabelValuesRequest{End: end, Label: "__name__"}); status.Code(err) != tc.code {
				t.Errorf("LabelValues: got %v, want %v", err, tc.code)
			}
			want := fmt.Sprintf(`# HELP vmbridge_store_requests_total StoreAPI requests by method and result.
# TYPE vmbridge_store_requests_total counter
vmbridge_store_requests_total{method="label_names",result=%q} 1
vmbridge_store_requests_total{method="label_values",result=%q} 1
`, tc.result, tc.result)
			if err := testutil.GatherAndCompare(registry, strings.NewReader(want), "vmbridge_store_requests_total"); err != nil {
				t.Error(err)
			}
			if (tc.log == "" && logs.Len() != 0) || (tc.log != "" && strings.Count(logs.String(), tc.log) != 2) {
				t.Errorf("unexpected logs: %s", &logs)
			}
		})
	}
}

func TestLabelNamesLimitIncludesExternalLabels(t *testing.T) {
	f := &fakeVM{names: []string{"__name__", "job", "zone"}}
	sc, _ := setup(t, f, 0)
	now := time.Now().UnixMilli()
	for limit, want := range map[int64]string{0: "__name__,job,prometheus_replica,zone", 2: "__name__,job", 3: "__name__,job,prometheus_replica"} {
		ln, err := sc.LabelNames(context.Background(), &thanospb.LabelNamesRequest{Start: now - 1000, End: now, Limit: limit})
		if err != nil || strings.Join(ln.GetNames(), ",") != want {
			t.Errorf("limit %d: got %v (%v), want %s", limit, ln.GetNames(), err, want)
		}
	}
}

func TestWithoutReplicaLabelsPreservesOrdinaryLabels(t *testing.T) {
	now := time.Now().UnixMilli()
	f := &fakeVM{
		series: []string{
			line("up", "a", `,"replica":"old"`, []int64{now}),
			line("up", "b", `,"replica":"old"`, []int64{now}),
		},
		names:    []string{"__name__", "job", "replica"},
		labelVal: `{"status":"success","data":["a","b"]}`,
	}
	sc, _ := setup(t, f, 0, func(o *Options) {
		o.ReplicaLabels = []string{"replica"}
		o.ExternalLabels = labels.FromStrings("replica", "vm-0")
	})
	ctx := t.Context()
	drop := []string{"job", "replica"}
	stream, err := sc.Series(ctx, &thanospb.SeriesRequest{
		MinTime: now - 60_000, MaxTime: now,
		Matchers: []*thanospb.LabelMatcher{{Name: "__name__", Value: "up"}}, WithoutReplicaLabels: drop,
	})
	if err != nil {
		t.Fatal(err)
	}
	series, _ := recv(t, stream)
	if len(series) != 2 {
		t.Fatalf("distinct jobs were merged: %v", series)
	}
	for i, s := range series {
		lbls := map[string]string{}
		for _, l := range s.GetLabels() {
			lbls[l.Name] = l.Value
		}
		if lbls["job"] != []string{"a", "b"}[i] || lbls["replica"] != "" {
			t.Fatalf("unexpected labels: %v", lbls)
		}
	}
	names, err := sc.LabelNames(ctx, &thanospb.LabelNamesRequest{Start: now - 60_000, End: now, WithoutReplicaLabels: drop})
	if err != nil || !slices.Equal(names.GetNames(), []string{"__name__", "job"}) {
		t.Fatalf("LabelNames = %v, %v", names, err)
	}
	for label, want := range map[string][]string{"job": {"a", "b"}, "replica": nil} {
		vals, err := sc.LabelValues(ctx, &thanospb.LabelValuesRequest{Start: now - 60_000, End: now, Label: label, WithoutReplicaLabels: drop})
		if err != nil || !slices.Equal(vals.GetValues(), want) {
			t.Fatalf("LabelValues(%q) = %v, %v", label, vals, err)
		}
	}
}

func TestSkipChunksPushesLimitWithExternalReplicaLabel(t *testing.T) {
	f := &fakeVM{}
	sc, _ := setup(t, f, 0)
	now := time.Now().UnixMilli()
	stream, err := sc.Series(t.Context(), &thanospb.SeriesRequest{
		MinTime: now - 60_000, MaxTime: now,
		Matchers:   []*thanospb.LabelMatcher{{Name: "__name__", Value: "up"}},
		SkipChunks: true, Limit: 5, WithoutReplicaLabels: []string{"prometheus_replica"},
	})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, stream)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seriesLimit != "5" {
		t.Fatalf("VictoriaMetrics limit = %q, want 5", f.seriesLimit)
	}
}

func TestAdvertisedMinTime(t *testing.T) {
	hour := time.Hour.Milliseconds()
	now := time.Now().UnixMilli()
	cases := []struct {
		name     string
		window   time.Duration
		oldest   int64 // 0 = no shipper
		wantFrom int64 // expected mint relative to now (ms, approx)
	}{
		{"no window serves full retention", 0, 0, -48 * hour},
		{"shipper up to date", 6 * time.Hour, now - 2*hour, -6 * hour},
		{"shipper behind extends window", 6 * time.Hour, now - 20*hour, -20 * hour},
		{"never beyond retention", 6 * time.Hour, now - 100*hour, -48 * hour},
	}
	for _, c := range cases {
		s := &Store{opts: Options{Retention: 48 * time.Hour, Window: c.window}}
		if c.oldest != 0 {
			o := c.oldest
			s.opts.OldestUnshipped = func() int64 { return o }
		}
		mint, _ := s.timestamps()
		if d := mint - (now + c.wantFrom); d < -1000 || d > 1000 {
			t.Errorf("%s: mint off by %dms", c.name, d)
		}
	}
}

// Every series must end up in exactly one shard, also with batched responses
// (Thanos Query does not filter SeriesBatch responses itself).
func TestSeriesSharding(t *testing.T) {
	now := time.Now().UnixMilli()
	f := &fakeVM{}
	for i := 0; i < 40; i++ {
		f.series = append(f.series, line("m", fmt.Sprintf("job%d", i), "", []int64{now - 1000}))
	}
	sc, _ := setup(t, f, 0)
	seen := map[string]int{}
	for idx := int64(0); idx < 4; idx++ {
		stream, err := sc.Series(context.Background(), &thanospb.SeriesRequest{MinTime: now - 3600_000, MaxTime: now, ResponseBatchSize: 64,
			Matchers:  []*thanospb.LabelMatcher{eq("__name__", "m")},
			ShardInfo: &thanospb.ShardInfo{ShardIndex: idx, TotalShards: 4, By: true, Labels: []string{"job"}}})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := recv(t, stream)
		if len(got) == 0 || len(got) == 40 {
			t.Fatalf("shard %d got %d of 40 series", idx, len(got))
		}
		for _, s := range got {
			seen[lstr(s)]++
		}
	}
	if len(seen) != 40 {
		t.Fatalf("%d distinct series over all shards, want 40", len(seen))
	}
	for l, n := range seen {
		if n != 1 {
			t.Fatalf("%s returned by %d shards", l, n)
		}
	}
}

// shardRequests runs the shards of one query concurrently and returns the
// series names per shard and errors per shard.
func shardRequests(t *testing.T, sc thanospb.StoreClient, now int64, shards []int64, ctxs []context.Context) ([][]string, []error) {
	t.Helper()
	out := make([][]string, len(shards))
	errs := make([]error, len(shards))
	var wg sync.WaitGroup
	for i, idx := range shards {
		wg.Add(1)
		go func(i int, idx int64) {
			defer wg.Done()
			ctx := context.Background()
			if ctxs != nil && ctxs[i] != nil {
				ctx = ctxs[i]
			}
			stream, err := sc.Series(ctx, &thanospb.SeriesRequest{MinTime: now - 3600_000, MaxTime: now, ResponseBatchSize: 64,
				Matchers:  []*thanospb.LabelMatcher{{Type: thanospb.LabelMatcher_RE, Name: "job", Value: "job.*"}},
				ShardInfo: &thanospb.ShardInfo{ShardIndex: idx, TotalShards: 4, By: true, Labels: []string{"job"}}})
			if err != nil {
				errs[i] = err
				return
			}
			for {
				resp, err := stream.Recv()
				if err == io.EOF {
					return
				}
				if err != nil {
					errs[i] = err
					return
				}
				for _, ser := range resp.GetBatch().GetSeries() {
					out[i] = append(out[i], lstr(ser))
				}
				if ser := resp.GetSeries(); ser != nil {
					out[i] = append(out[i], lstr(ser))
				}
			}
		}(i, idx)
	}
	wg.Wait()
	return out, errs
}

func shardFixture(n int) *fakeVM {
	now := time.Now().UnixMilli()
	f := &fakeVM{}
	for i := 0; i < n; i++ {
		f.series = append(f.series, line("m", fmt.Sprintf("job%d", i), "", []int64{now - 1000}))
	}
	return f
}

func TestShardedRequestsShareOneExport(t *testing.T) {
	f := shardFixture(40)
	sc, _ := setup(t, f, 0, func(o *Options) { o.CoalesceWait = 5 * time.Second }) // must start once all 4 arrived
	start := time.Now()
	out, errs := shardRequests(t, sc, time.Now().UnixMilli(), []int64{0, 1, 2, 3}, nil)
	if time.Since(start) > 2*time.Second {
		t.Fatal("the export should start as soon as all shards arrived, not after the coalesce wait")
	}
	seen := map[string]int{}
	for i, names := range out {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if len(names) == 0 || len(names) == 40 {
			t.Fatalf("shard %d got %d of 40 series", i, len(names))
		}
		for _, n := range names {
			seen[n]++
		}
	}
	if len(seen) != 40 {
		t.Fatalf("%d distinct series over all shards, want 40", len(seen))
	}
	for n, c := range seen {
		if c != 1 {
			t.Fatalf("%s returned by %d shards", n, c)
		}
	}
	if got := f.exportCalls(); got != 1 {
		t.Fatalf("4 shards of one query must share one export, got %d", got)
	}
}

func TestNewShardDoesNotJoinRetiredExport(t *testing.T) {
	s := &Store{groups: make(map[exportKey]*exportGroup)}
	r := &thanospb.SeriesRequest{ShardInfo: &thanospb.ShardInfo{TotalShards: 4}}
	old, leader := s.join(r, "up", nil, &sink{})
	if !leader {
		t.Fatal("first shard should start an export")
	}
	defer old.cancel()
	// Pause the last sink's release between decrementing and canceling.
	old.active.Store(0)
	fresh, leader := s.join(r, "up", nil, &sink{})
	defer fresh.cancel()
	if !leader || fresh == old {
		t.Fatal("new request joined an export about to be canceled")
	}
	if sibling, leader := s.join(r, "up", nil, &sink{}); leader || sibling != fresh {
		defer sibling.cancel()
		t.Fatal("a pending export with active sinks should still be shared")
	}
}

func TestCoalescingWithMissingShard(t *testing.T) {
	f := shardFixture(40)
	sc, _ := setup(t, f, 0)
	out, errs := shardRequests(t, sc, time.Now().UnixMilli(), []int64{0, 1, 3}, nil) // shard 2 never comes
	total := 0
	for i := range out {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		total += len(out[i])
	}
	if got := f.exportCalls(); got != 1 {
		t.Fatalf("want one shared export after the coalesce wait, got %d", got)
	}
	if total == 0 || total == 40 {
		t.Fatalf("three shards should get part of the series, got %d", total)
	}
}

func TestCancelledShardDoesNotAffectSiblings(t *testing.T) {
	f := shardFixture(40)
	f.delay = 10 * time.Millisecond // export takes ~400ms
	sc, _ := setup(t, f, 0)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(100*time.Millisecond, cancel)
	out, errs := shardRequests(t, sc, time.Now().UnixMilli(), []int64{0, 1, 2, 3}, []context.Context{ctx, nil, nil, nil})
	if status.Code(errs[0]) != codes.Canceled {
		t.Fatalf("cancelled shard: %v", errs[0])
	}
	// The siblings must return exactly their own shard.
	for i, idx := range []int64{1, 2, 3} {
		if errs[i+1] != nil {
			t.Fatal(errs[i+1])
		}
		m := shard.New(true, []string{"job"}, 4, idx)
		want := 0
		for j := 0; j < 40; j++ {
			if m.Matches(labels.FromStrings("__name__", "m", "job", fmt.Sprintf("job%d", j), "prometheus_replica", "vm-0")) {
				want++
			}
		}
		if len(out[i+1]) != want {
			t.Fatalf("shard %d: %d series, want %d", idx, len(out[i+1]), want)
		}
	}
	if got := f.exportCalls(); got != 1 {
		t.Fatalf("want one shared export, got %d", got)
	}
}

func TestSampleLimitPerShard(t *testing.T) {
	f := shardFixture(40)
	sc, _ := setup(t, f, 0, func(o *Options) { o.MaxSamplesPerRequest = 2 })
	_, errs := shardRequests(t, sc, time.Now().UnixMilli(), []int64{0, 1, 2, 3}, nil)
	for i, err := range errs {
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("shard %d: want ResourceExhausted, got %v", i, err)
		}
	}
}

// seriesDump renders a Series response with its chunks' bytes, for exact comparisons.
func seriesDump(t *testing.T, sc thanospb.StoreClient, req *thanospb.SeriesRequest) string {
	t.Helper()
	stream, err := sc.Series(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := recv(t, stream)
	var b strings.Builder
	for _, s := range got {
		b.WriteString(lstr(s))
		for _, c := range s.GetChunks() {
			fmt.Fprintf(&b, " [%d..%d %x]", c.GetMinTime(), c.GetMaxTime(), c.GetRaw().GetData())
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func TestSeriesNativeExport(t *testing.T) {
	now := time.Now().UnixMilli() / 1000 * 1000
	step := int64(15_000)
	ts := func(from, n int64) []int64 {
		var out []int64
		for i := int64(0); i < n; i++ {
			out = append(out, now-from+i*step)
		}
		return out
	}
	mant := func(n, base int64) []int64 {
		var out []int64
		for i := int64(0); i < n; i++ {
			out = append(out, base+i*3)
		}
		return out
	}
	// "a" arrives as two storage blocks reaching outside the requested range on
	// both sides; "b" as one block inside it.
	a1, a2 := ts(600_000, 20), ts(300_000, 20)
	blocks := []nativetest.Block{
		{Name: "up", Labels: []string{"job", "a"}, Ts: a1, Mantissas: mant(20, 100)},
		{Name: "up", Labels: []string{"job", "a"}, Ts: a2, Mantissas: mant(20, 160)},
		{Name: "up", Labels: []string{"job", "b"}, Ts: ts(240_000, 4), Mantissas: mant(4, 7)},
	}
	mint, maxt := now-540_000, now-30_000
	// The same samples as JSON, trimmed to [mint, maxt] like VictoriaMetrics does.
	var lines []string
	for _, job := range []string{"a", "b"} {
		var tss, vals []string
		for _, b := range blocks {
			if b.Labels[1] != job {
				continue
			}
			for i, t := range b.Ts {
				if t >= mint && t <= maxt {
					tss, vals = append(tss, strconv.FormatInt(t, 10)), append(vals, strconv.FormatInt(b.Mantissas[i], 10))
				}
			}
		}
		lines = append(lines, fmt.Sprintf(`{"metric":{"__name__":"up","job":%q},"values":[%s],"timestamps":[%s]}`, job, strings.Join(vals, ","), strings.Join(tss, ",")))
	}
	req := &thanospb.SeriesRequest{MinTime: mint, MaxTime: maxt, Matchers: []*thanospb.LabelMatcher{eq("__name__", "up")}}

	native := &fakeVM{native: func(w http.ResponseWriter, _ *http.Request) { nativetest.Write(w, mint, maxt, blocks...) }}
	scNative, _ := setup(t, native, 64<<20, func(o *Options) { o.ExportFormat = "" }) // default: native
	gotNative := seriesDump(t, scNative, req)
	if native.nativeN != 1 || native.exportCalls() != 0 {
		t.Fatalf("want one native export and no JSON export, got %d and %d", native.nativeN, native.exportCalls())
	}

	scJSON, _ := setup(t, &fakeVM{series: lines}, 64<<20)
	if gotJSON := seriesDump(t, scJSON, req); gotNative != gotJSON {
		t.Fatalf("native and JSON exports must give identical series and chunks:\nnative:\n%s\njson:\n%s", gotNative, gotJSON)
	}

	// Trimmed to the range (inclusive) and the two fragments joined.
	stream, err := scNative.Series(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := recv(t, stream)
	var aTs []int64
	for _, c := range got[0].GetChunks() {
		tts, _, err := xorchunk.Decode(c.GetRaw().GetData(), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		aTs = append(aTs, tts...)
	}
	if len(got) != 2 || aTs[0] != mint || aTs[len(aTs)-1] != maxt || len(aTs) != int((maxt-mint)/step)+1 {
		t.Fatalf("series a: %d samples from %d to %d, want %d..%d every %d", len(aTs), aTs[0], aTs[len(aTs)-1], mint, maxt, step)
	}
}

func TestSeriesNativeFallsBackToJSON(t *testing.T) {
	now := time.Now().UnixMilli()
	lines := []string{line("up", "a", "", []int64{now - 60_000, now - 30_000})}
	req := &thanospb.SeriesRequest{MinTime: now - 3600_000, MaxTime: now, Matchers: []*thanospb.LabelMatcher{eq("__name__", "up")}}
	for name, native := range map[string]http.HandlerFunc{
		"endpoint missing":    nil,
		"not a native export": func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "<html>proxy login</html>") },
		// A complete response VictoriaMetrics would never send (a truncated one is
		// a network error instead, retried with the native export).
		"undecodable contents": func(w http.ResponseWriter, _ *http.Request) { nativetest.Write(w, 10, 5) },
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeVM{series: lines, native: native}
			sc, _ := setup(t, f, 64<<20, func(o *Options) { o.ExportFormat = vm.FormatNative })
			for i := 0; i < 3; i++ {
				if dump := seriesDump(t, sc, req); !strings.Contains(dump, `job="a"`) {
					t.Fatalf("request %d: no data after the fallback: %q", i, dump)
				}
			}
			if f.nativeN != 1 || f.exportCalls() != 3 {
				t.Fatalf("want the native export tried once, then JSON for every request: %d native, %d JSON", f.nativeN, f.exportCalls())
			}
		})
	}
}

func TestTmpDirKeepsOtherFiles(t *testing.T) {
	dir := t.TempDir()
	other, spill := filepath.Join(dir, "data", "important"), filepath.Join(dir, "vmbridge-store", "series-1-1", "run")
	for _, f := range []string{other, spill} {
		if err := os.MkdirAll(filepath.Dir(f), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	setup(t, &fakeVM{}, 0, func(o *Options) { o.TmpDir = dir })
	if _, err := os.Stat(other); err != nil {
		t.Errorf("--store.tmp-dir can hold other files, they must stay: %v", err)
	}
	if _, err := os.Stat(spill); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("spill files of an earlier run must be removed, got %v", err)
	}
}

func TestInvalidUTF8FromVictoriaMetrics(t *testing.T) {
	now := time.Now().UnixMilli()
	const bad, want = "b\xff\xfed", "b\uFFFD\uFFFDd"
	f := &fakeVM{series: []string{strings.Replace(line("up", "JOB", "", []int64{now - 1000}), "JOB", bad, 1)}, labelVal: `{"status":"success","data":["` + bad + `","ok"]}`,
		native: func(w http.ResponseWriter, _ *http.Request) {
			nativetest.Write(w, now-1000, now, nativetest.Block{Name: "up", Labels: []string{"job", bad}, Ts: []int64{now - 1000}, Mantissas: []int64{1}})
		}}
	for _, format := range []vm.ExportFormat{vm.FormatJSON, vm.FormatNative} {
		sc, _ := setup(t, f, 0, func(o *Options) { o.ExportFormat = format })
		stream, err := sc.Series(t.Context(), &thanospb.SeriesRequest{MinTime: now - 60000, MaxTime: now, Matchers: []*thanospb.LabelMatcher{eq("__name__", "up")}})
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := recv(t, stream); len(got) != 1 || !strings.Contains(lstr(got[0]), want) {
			t.Errorf("%s: %v", format, got)
		}
	}
	sc, _ := setup(t, f, 0)
	r, err := sc.LabelValues(t.Context(), &thanospb.LabelValuesRequest{Label: "job", Start: now - 60000, End: now})
	if err != nil || !slices.Contains(r.GetValues(), want) {
		t.Errorf("label values %q, %v", r.GetValues(), err)
	}
}

func TestMatcherThatMatchesNothing(t *testing.T) {
	now := time.Now().UnixMilli()
	f := &fakeVM{series: []string{line("up", "a", "", []int64{now - 1000})}}
	sc, _ := setup(t, f, 0)
	stream, err := sc.Series(t.Context(), &thanospb.SeriesRequest{MinTime: now - 60000, MaxTime: now, Matchers: []*thanospb.LabelMatcher{
		eq("__name__", "up"), {Type: thanospb.LabelMatcher_NRE, Name: "job", Value: ".*"}}})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := recv(t, stream); len(got) != 0 || f.exportCalls() != 0 {
		t.Fatalf(`job!~".*" matches nothing in Prometheus, got %v after %d exports`, got, f.exportCalls())
	}
}
