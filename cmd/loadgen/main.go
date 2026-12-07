// Command loadgen writes synthetic, Kubernetes-like series for one time window
// into VictoriaMetrics via /api/v1/import, to scale-test the block builder.
//
//	loadgen --vm.url=http://localhost:8428 --series=5000000 --start=2026-12-07T08:00:00Z --duration=2h --interval=30s
package main

import (
	"bufio"
	"compress/gzip"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	vmURL := flag.String("vm.url", "http://localhost:8428", "VictoriaMetrics URL")
	series := flag.Int("series", 1_000_000, "number of series")
	startS := flag.String("start", "", "window start (RFC3339), default: 3h ago aligned to 2h")
	dur := flag.Duration("duration", 2*time.Hour, "window length")
	interval := flag.Duration("interval", 30*time.Second, "sample interval")
	workers := flag.Int("workers", 4, "parallel import streams")
	flag.Parse()

	var start time.Time
	if *startS == "" {
		start = time.Now().Add(-3 * time.Hour).Truncate(2 * time.Hour)
	} else {
		var err error
		if start, err = time.Parse(time.RFC3339, *startS); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	n := int(*dur / *interval)
	ts := make([]int64, n)
	for i := range ts {
		ts[i] = start.Add(time.Duration(i) * *interval).UnixMilli()
	}
	var tsJSON []byte
	for i, t := range ts {
		if i > 0 {
			tsJSON = append(tsJSON, ',')
		}
		tsJSON = strconv.AppendInt(tsJSON, t, 10)
	}

	var done atomic.Int64
	var wg sync.WaitGroup
	t0 := time.Now()
	per := (*series + *workers - 1) / *workers
	errs := make(chan error, *workers)
	for w := 0; w < *workers; w++ {
		from, to := w*per, min((w+1)*per, *series)
		wg.Add(1)
		go func() {
			defer wg.Done()
			pr, pw := io.Pipe()
			go func() {
				gz := gzip.NewWriter(pw)
				bw := bufio.NewWriterSize(gz, 1<<20)
				rng := rand.New(rand.NewSource(int64(from)))
				var line []byte
				for i := from; i < to; i++ {
					line = appendSeries(line[:0], i, rng, tsJSON, n)
					if _, err := bw.Write(line); err != nil {
						pw.CloseWithError(err)
						return
					}
					if c := done.Add(1); c%500_000 == 0 {
						fmt.Fprintf(os.Stderr, "%d series written (%.0fs)\n", c, time.Since(t0).Seconds())
					}
				}
				_ = bw.Flush()
				_ = gz.Close()
				_ = pw.Close()
			}()
			req, _ := http.NewRequest(http.MethodPost, *vmURL+"/api/v1/import", pr)
			req.Header.Set("Content-Encoding", "gzip")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errs <- err
				return
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode/100 != 2 {
				errs <- fmt.Errorf("import: %s: %s", resp.Status, b)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	fmt.Printf("imported %d series x %d samples in %s (window %s .. %s)\n", *series, n, time.Since(t0).Round(time.Second),
		start.UTC().Format(time.RFC3339), start.Add(*dur).UTC().Format(time.RFC3339))
}

var metricNames = func() []string {
	base := []string{"container_cpu_usage_seconds_total", "container_memory_working_set_bytes", "http_requests_total",
		"http_request_duration_seconds_bucket", "kube_pod_status_phase", "node_network_receive_bytes_total", "grpc_server_handled_total"}
	var out []string
	for i := 0; i < 1000; i++ {
		out = append(out, fmt.Sprintf("%s_%d", base[i%len(base)], i/len(base)))
	}
	return out
}()

// appendSeries renders one /api/v1/import JSON line. Series identity is a
// mixed-radix decomposition of i over realistic label cardinalities
// (1000 metric names x 2000 pods x 5 containers = 10M combinations, ~3k
// distinct label values), e.g. ~45k distinct label pairs for 1.5M series in a typical Kubernetes cluster.
// Values compress like real data: integer counter increments, slow gauges.
func appendSeries(b []byte, i int, rng *rand.Rand, tsJSON []byte, n int) []byte {
	name := i % 1000
	pod := (i / 1000) % 2000
	container := (i / 2_000_000) % 5
	b = append(b, `{"metric":{"__name__":"`...)
	b = append(b, metricNames[name]...)
	b = append(b, `","namespace":"team-`...)
	b = strconv.AppendInt(b, int64(pod%60), 10)
	b = append(b, `","pod":"app-`...)
	b = strconv.AppendInt(b, int64(pod), 36)
	b = append(b, `-7d9f8b6c5-x`...)
	b = strconv.AppendInt(b, int64(pod%97), 36)
	b = append(b, `","container":"c`...)
	b = strconv.AppendInt(b, int64(container), 10)
	b = append(b, `","instance":"10.0.`...)
	b = strconv.AppendInt(b, int64(pod%250), 10)
	b = append(b, `.7:8080","job":"kubernetes-pods"},"values":[`...)
	counter := name%2 == 0
	v := float64(rng.Intn(100000))
	for k := 0; k < n; k++ {
		if k > 0 {
			b = append(b, ',')
		}
		if counter {
			v += float64(rng.Intn(5))
		} else if rng.Intn(10) == 0 {
			v = float64(rng.Intn(1000)) / 10
		}
		b = strconv.AppendFloat(b, v, 'f', -1, 64)
	}
	b = append(b, `],"timestamps":[`...)
	b = append(b, tsJSON...)
	b = append(b, "]}\n"...)
	return b
}
