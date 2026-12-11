package store

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"net"

	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// rangeVM serves fixed per-series samples filtered by start/end; with
// reduce_mem_usage it returns every series as two overlapping fragments.
type rangeVM struct {
	series map[string][][2]float64 // name -> (ts ms, value)
}

func (f *rangeVM) handler(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if r.URL.Path != "/api/v1/export" {
		http.NotFound(w, r)
		return
	}
	start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
	end, _ := strconv.ParseFloat(r.Form.Get("end"), 64)
	match := r.Form.Get("match[]")
	reduce := r.Form.Get("reduce_mem_usage") == "1"
	names := make([]string, 0, len(f.series))
	for n := range f.series {
		if strings.Contains(match, `__name__="`) && !strings.Contains(match, `"`+n+`"`) {
			continue
		}
		names = append(names, n)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names))) // VM output is not sorted
	line := func(name string, ss [][2]float64) {
		var ts, vs []string
		for _, s := range ss {
			ts = append(ts, strconv.FormatInt(int64(s[0]), 10))
			if math.Float64bits(s[1]) == value.StaleNaN {
				vs = append(vs, "null")
			} else {
				vs = append(vs, strconv.FormatFloat(s[1], 'g', -1, 64))
			}
		}
		if len(ts) > 0 {
			fmt.Fprintf(w, `{"metric":{"__name__":%q,"job":"j"},"values":[%s],"timestamps":[%s]}`+"\n", name, strings.Join(vs, ","), strings.Join(ts, ","))
		}
	}
	for _, n := range names {
		var in [][2]float64
		for _, s := range f.series[n] {
			if s[0] >= start*1000 && s[0] <= end*1000 {
				in = append(in, s)
			}
		}
		if reduce && len(in) > 10 {
			mid := len(in) / 2
			line(n, in[mid-3:]) // overlapping fragments, later part first
			line(n, in[:mid+3])
			continue
		}
		line(n, in)
	}
}

// blockChunks reads the raw chunk bytes per series (by __name__) from a block dir.
func blockChunks(t *testing.T, dir string) map[string][][]byte {
	t.Helper()
	b, err := tsdb.OpenBlock(nil, dir, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ir, err := b.Index()
	if err != nil {
		t.Fatal(err)
	}
	defer ir.Close()
	cr, err := b.Chunks()
	if err != nil {
		t.Fatal(err)
	}
	defer cr.Close()
	k, v := index.AllPostingsKey()
	p, err := ir.Postings(context.Background(), k, v)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][][]byte{}
	var sb labels.ScratchBuilder
	for p.Next() {
		var metas []chunks.Meta
		if err := ir.Series(p.At(), &sb, &metas); err != nil {
			t.Fatal(err)
		}
		name := sb.Labels().Get("__name__")
		for _, m := range metas {
			c, _, err := cr.ChunkOrIterable(m)
			if err != nil {
				t.Fatal(err)
			}
			out[name] = append(out[name], append([]byte(nil), c.Bytes()...))
		}
	}
	return out
}

func TestHandoffChunksIdenticalToBlock(t *testing.T) {
	const w = int64(2 * time.Hour / time.Millisecond)
	now := time.Now().UnixMilli()
	W := (now - 5*w/2) / w * w // a complete window that is "in the bucket"
	f := &rangeVM{series: map[string][][2]float64{}}
	for i, name := range []string{"m1", "m2", "m3"} {
		for ts := W - w/2; ts < now-60_000; ts += 30_000 {
			v := float64(ts/1000%977) + float64(i)
			if name == "m2" && ts == W+w/2 {
				v = math.Float64frombits(value.StaleNaN)
			}
			f.series[name] = append(f.series[name], [2]float64{float64(ts), v})
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	defer srv.Close()
	vmc, err := vm.New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}

	// The block the shipper would have uploaded for window W.
	st, err := blockbuilder.Build(context.Background(), slog.New(slog.DiscardHandler), blockbuilder.Options{
		Dir: t.TempDir(), ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"),
	}, W, W+w, func(ctx context.Context, fn func(*vm.Series) error) error {
		return vmc.ExportFragments(ctx, []string{`{__name__=~".+"}`}, W, W+w-1, fn)
	})
	if err != nil {
		t.Fatal(err)
	}
	want := blockChunks(t, st.Dir)

	serve := func(inBucket func(int64) bool) thanospb.StoreClient {
		store := New(vmc, Options{ExternalLabels: labels.FromStrings("prometheus_replica", "vm-0"), Retention: 48 * time.Hour,
			TmpDir: t.TempDir(), CoalesceWait: 10 * time.Millisecond, ChunkWindow: w, InBucket: inBucket}, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
		lis := bufconn.Listen(1 << 20)
		gs := grpc.NewServer()
		thanospb.RegisterStoreServer(gs, store)
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(gs.Stop)
		conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return thanospb.NewStoreClient(conn)
	}
	// windowW returns, per series, the chunks of window W the StoreAPI returns
	// for a query that starts and ends inside windows (W in the bucket, W+w open).
	windowW := func(sc thanospb.StoreClient, sel *thanospb.LabelMatcher) map[string][][]byte {
		stream, err := sc.Series(context.Background(), &thanospb.SeriesRequest{MinTime: W + w/4, MaxTime: W + w + w/4,
			Matchers: []*thanospb.LabelMatcher{sel}, ResponseBatchSize: 16})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string][][]byte{}
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				return out
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range resp.GetBatch().GetSeries() {
				name := ""
				for _, l := range s.GetLabels() {
					if l.GetName() == "__name__" {
						name = l.GetValue()
					}
				}
				if _, ok := out[name]; !ok {
					out[name] = nil
				}
				for _, c := range s.GetChunks() {
					raw := c.GetRaw()
					if raw.GetHash() != xxhash.Sum64(raw.GetData()) {
						t.Fatalf("%s: chunk hash must be xxhash64 of the data (like Store Gateway)", name)
					}
					if c.GetMinTime()/w != c.GetMaxTime()/w {
						t.Fatalf("%s: chunk crosses a window boundary", name)
					}
					if c.GetMinTime() >= W && c.GetMaxTime() < W+w {
						out[name] = append(out[name], raw.GetData())
					}
				}
			}
		}
	}
	// identical reports whether every returned series has exactly the block's chunks.
	identical := func(got map[string][][]byte) bool {
		for name, chks := range got {
			if len(chks) != len(want[name]) {
				return false
			}
			for i := range chks {
				if string(chks[i]) != string(want[name][i]) {
					return false
				}
			}
		}
		return true
	}

	aligned := serve(func(ws int64) bool { return ws == W })
	unaligned := serve(nil)
	for _, sel := range []*thanospb.LabelMatcher{
		{Type: thanospb.LabelMatcher_RE, Name: "__name__", Value: "m.*"}, // broad: fragments, merged
		{Type: thanospb.LabelMatcher_EQ, Name: "__name__", Value: "m2"},  // exact name: plain export
	} {
		t.Run(sel.GetValue(), func(t *testing.T) {
			got := windowW(aligned, sel)
			if len(got) == 0 {
				t.Fatal("no series returned")
			}
			if !identical(got) {
				t.Fatal("chunks of a window in the bucket must be byte-identical to the block's")
			}
			if identical(windowW(unaligned, sel)) {
				t.Fatal("without aligning to the window the chunks should differ (the test would not detect a regression)")
			}
			// Chunks outside the requested range are not returned, even though the
			// export covers the whole window.
			stream, err := aligned.Series(context.Background(), &thanospb.SeriesRequest{MinTime: W + w/2, MaxTime: W + w/2 + 60_000,
				Matchers: []*thanospb.LabelMatcher{sel}})
			if err != nil {
				t.Fatal(err)
			}
			for {
				resp, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range resp.GetSeries().GetChunks() {
					if c.GetMaxTime() < W+w/2 || c.GetMinTime() > W+w/2+60_000 {
						t.Fatalf("chunk %d-%d outside the requested range", c.GetMinTime(), c.GetMaxTime())
					}
				}
			}
		})
	}
}
