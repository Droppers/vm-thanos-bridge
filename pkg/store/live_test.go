package store

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"strings"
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

// TestSeriesNativeMatchesJSONLive imports data into a real VictoriaMetrics and
// checks that Series() returns identical series and chunk bytes with the native
// and the JSON export, for whole and partial ranges and for exact and broad
// selectors. test/e2e-smoke.sh runs it (single-node and cluster); it uses the
// same environment variables as pkg/vm's TestNativeMatchesJSONLive.
func TestSeriesNativeMatchesJSONLive(t *testing.T) {
	vmURL, importURL, flushURL := os.Getenv("VMBRIDGE_TEST_VM_URL"), os.Getenv("VMBRIDGE_TEST_IMPORT_URL"), os.Getenv("VMBRIDGE_TEST_FLUSH_URL")
	if vmURL == "" || importURL == "" {
		t.Skip("set VMBRIDGE_TEST_VM_URL and VMBRIDGE_TEST_IMPORT_URL to run against VictoriaMetrics")
	}
	// 30h back, two 2h windows: outside the smoke test's backfill.
	end := time.Now().Add(-30*time.Hour).Truncate(2*time.Hour).UnixMilli() - 1
	start := end + 1 - 4*3600*1000
	run := fmt.Sprint(time.Now().UnixNano())
	rng := rand.New(rand.NewSource(2))

	type series struct {
		labels map[string]string
		ts     []int64
		vs     []string
	}
	var all []series
	add := func(name, kind string, step int64, val func(i int) string) {
		s := series{labels: map[string]string{"__name__": name, "run": run, "kind": kind}}
		for t := start; t <= end; t += step {
			s.ts = append(s.ts, t)
			s.vs = append(s.vs, val(len(s.ts)-1))
		}
		all = append(all, s)
	}
	for i := range 30 {
		add("vmbridge_store_live_a", fmt.Sprint("random", i), 30_000, func(int) string { return fmt.Sprint(rng.NormFloat64() * 1e3) })
	}
	add("vmbridge_store_live_a", "counter", 15_000, func(i int) string { return fmt.Sprint(i * 3) })
	add("vmbridge_store_live_b", "big", 1_000, func(int) string { return fmt.Sprint(rng.Intn(1000)) }) // many storage blocks
	specials := []string{"1", `"Inf"`, `"-Inf"`, "0.25"}
	add("vmbridge_store_live_b", "specials", 30_000, func(i int) string { return specials[i%len(specials)] })

	// Two halves, flushed in between, so series span several parts.
	for half := range 2 {
		var b strings.Builder
		for _, s := range all {
			n := len(s.ts) / 2
			ts, vs := s.ts[:n], s.vs[:n]
			if half == 1 {
				ts, vs = s.ts[n:], s.vs[n:]
			}
			metric, _ := json.Marshal(s.labels)
			tss := make([]string, len(ts))
			for i, t := range ts {
				tss[i] = fmt.Sprint(t)
			}
			fmt.Fprintf(&b, `{"metric":%s,"values":[%s],"timestamps":[%s]}`+"\n", metric, strings.Join(vs, ","), strings.Join(tss, ","))
		}
		resp, err := http.Post(importURL, "application/json", strings.NewReader(b.String()))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			t.Fatalf("import: %s", resp.Status)
		}
		if flushURL != "" {
			if resp, err := http.Post(flushURL, "", nil); err == nil { // POST: VictoriaMetrics v1.158.0+ rejects GET
				resp.Body.Close()
			}
		}
	}

	c, err := vm.New(vmURL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	newStore := func(format vm.ExportFormat) thanospb.StoreClient {
		st := New(c, Options{ExportFormat: format, ExternalLabels: labels.FromStrings("prometheus_replica", "live"),
			Retention: 48 * time.Hour, ChunkWindow: 2 * 3600 * 1000, TmpDir: t.TempDir(), SortBufferBytes: 64 << 20},
			log.NewNopLogger(), prometheus.NewRegistry())
		lis := bufconn.Listen(1 << 20)
		srv := grpc.NewServer(grpc.MaxSendMsgSize(1 << 30))
		thanospb.RegisterStoreServer(srv, st)
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(srv.Stop)
		conn, err := grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(1<<30)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return thanospb.NewStoreClient(conn)
	}
	native, jsonStore := newStore(vm.FormatNative), newStore(vm.FormatJSON)

	exact := []*thanospb.LabelMatcher{eq("__name__", "vmbridge_store_live_a"), eq("run", run)}
	broad := []*thanospb.LabelMatcher{{Type: thanospb.LabelMatcher_RE, Name: "__name__", Value: "vmbridge_store_live_.*"}, eq("run", run)}
	ranges := [][2]int64{
		{start, end}, // both windows, whole
		{start + 17*60_000 + 3_000, end - 41*60_000}, // starting and ending inside storage blocks
		{end - 5*60_000, end},                        // like an alert query
	}

	// Wait until VictoriaMetrics returns everything (cluster ingestion is asynchronous).
	want := 0
	for _, s := range all {
		want += len(s.ts)
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		got := countSamples(t, jsonStore, &thanospb.SeriesRequest{MinTime: start, MaxTime: end, Matchers: broad})
		if got == want {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("VictoriaMetrics returned %d samples, want %d", got, want)
		}
		time.Sleep(time.Second)
	}
	for _, m := range [][]*thanospb.LabelMatcher{exact, broad} {
		for _, r := range ranges {
			req := &thanospb.SeriesRequest{MinTime: r[0], MaxTime: r[1], Matchers: m}
			n, j := seriesDump(t, native, req), seriesDump(t, jsonStore, req)
			if n == "" || n != j {
				t.Fatalf("matchers %v, range %d..%d: native and JSON differ (or are empty)\nnative (%d bytes):\n%.2000s\njson (%d bytes):\n%.2000s",
					m, r[0], r[1], len(n), n, len(j), j)
			}
			t.Logf("matchers %s, %.0f minutes: %d series identical", m[0].GetValue(), math.Round(float64(r[1]-r[0])/60_000), strings.Count(n, "\n"))
		}
	}
}

func countSamples(t *testing.T, sc thanospb.StoreClient, req *thanospb.SeriesRequest) int {
	t.Helper()
	stream, err := sc.Series(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := recv(t, stream)
	n := 0
	for _, s := range got {
		for _, c := range s.GetChunks() {
			ts, _, err := xorchunk.Decode(c.GetRaw().GetData(), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			n += len(ts)
		}
	}
	return n
}
