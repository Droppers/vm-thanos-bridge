package store

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

type fakeVM struct {
	mu       sync.Mutex
	exports  []map[string]string // form values of export calls
	series   []string            // export lines
	labelVal string              // body for label values
}

func (f *fakeVM) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/api/v1/export":
			f.mu.Lock()
			f.exports = append(f.exports, map[string]string{"match": r.Form.Get("match[]"), "reduce": r.Form.Get("reduce_mem_usage")})
			f.mu.Unlock()
			_, _ = io.WriteString(w, strings.Join(f.series, "\n")+"\n")
		case "/api/v1/label/job/values":
			_, _ = io.WriteString(w, f.labelVal)
		case "/api/v1/series":
			_, _ = io.WriteString(w, `{"status":"success","data":[]}`)
		default:
			http.NotFound(w, r)
		}
	}
}

func setup(t *testing.T, f *fakeVM, sortBuffer int) (thanospb.StoreClient, thanospb.InfoClient) {
	t.Helper()
	vmSrv := httptest.NewServer(f.handler(t))
	t.Cleanup(vmSrv.Close)
	c, err := vm.New(vmSrv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	st := New(c, Options{ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"), Retention: 48 * time.Hour,
		TmpDir: t.TempDir(), SortBufferBytes: sortBuffer}, log.NewNopLogger(), prometheus.NewRegistry())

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
