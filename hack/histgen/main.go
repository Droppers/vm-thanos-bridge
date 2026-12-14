// Command histgen writes deterministic test histograms for the native
// histogram end-to-end test (test/e2e-native-histograms.sh):
//
//   - Prometheus native histograms (exponential buckets) via remote write to
//     every --write-url, in time order (VictoriaMetrics splits them into vmrange
//     buckets; a Prometheus receiving the same data is the reference);
//   - a histogram in the VictoriaMetrics/metrics layout (vmrange buckets,
//     _count, _sum) via /api/v1/import to --import-url.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb"
	"github.com/Droppers/vm-thanos-bridge/pkg/thanospb/promcopypb"
)

type multi []string

func (m *multi) String() string     { return strings.Join(*m, ",") }
func (m *multi) Set(s string) error { *m = append(*m, s); return nil }

// hist is a cumulative exponential histogram.
type hist struct {
	labels   []string
	schema   int32
	zt       float64
	zero     uint64
	pos, neg map[int32]uint64
	count    uint64
	sum      float64
}

func (h *hist) observe(v float64) {
	h.count++
	h.sum += v
	switch {
	case math.Abs(v) <= h.zt:
		h.zero++
	case v > 0:
		h.pos[bucketIndex(v, h.schema)]++
	default:
		h.neg[bucketIndex(-v, h.schema)]++
	}
}

func bucketIndex(v float64, schema int32) int32 {
	return int32(math.Ceil(math.Log2(v) * math.Ldexp(1, int(schema))))
}

// reduce lowers the resolution like client_golang does (buckets merge, counts stay).
func (h *hist) reduce(schema int32) {
	shift := h.schema - schema
	merge := func(m map[int32]uint64) map[int32]uint64 {
		out := map[int32]uint64{}
		for i, c := range m {
			out[((i-1)>>shift)+1] += c
		}
		return out
	}
	h.pos, h.neg, h.schema = merge(h.pos), merge(h.neg), schema
}

func (h *hist) reset() {
	h.zero, h.count, h.sum = 0, 0, 0
	h.pos, h.neg = map[int32]uint64{}, map[int32]uint64{}
}

func spans(m map[int32]uint64) ([]*promcopypb.BucketSpan, []int64) {
	idx := slices.Sorted(maps.Keys(m))
	var ss []*promcopypb.BucketSpan
	var deltas []int64
	prev := int64(0)
	for k, i := range idx {
		switch {
		case k == 0:
			ss = append(ss, &promcopypb.BucketSpan{Offset: i, Length: 1})
		case i == idx[k-1]+1:
			ss[len(ss)-1].Length++
		default:
			ss = append(ss, &promcopypb.BucketSpan{Offset: i - idx[k-1] - 1, Length: 1})
		}
		c := int64(m[i])
		deltas = append(deltas, c-prev)
		prev = c
	}
	return ss, deltas
}

func (h *hist) sample(ts int64) *promcopypb.Histogram {
	p := &promcopypb.Histogram{Count: &promcopypb.Histogram_CountInt{CountInt: h.count}, Sum: h.sum, Schema: h.schema,
		ZeroThreshold: h.zt, ZeroCount: &promcopypb.Histogram_ZeroCountInt{ZeroCountInt: h.zero}, Timestamp: ts}
	p.PositiveSpans, p.PositiveDeltas = spans(h.pos)
	p.NegativeSpans, p.NegativeDeltas = spans(h.neg)
	return p
}

func protoLabels(kv []string) []*labelpb.Label {
	var out []*labelpb.Label
	for i := 0; i < len(kv); i += 2 {
		out = append(out, &labelpb.Label{Name: kv[i], Value: kv[i+1]})
	}
	slices.SortFunc(out, func(a, b *labelpb.Label) int { return strings.Compare(a.GetName(), b.GetName()) })
	return out
}

func post(url, contentType string, body []byte, headers map[string]string) {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		log.Fatalf("%s: %s: %s", url, resp.Status, b)
	}
}

// remoteWrite sends a Prometheus remote write 1.0 request.
func remoteWrite(url string, tss []*promcopypb.TimeSeries) {
	var b []byte
	for _, ts := range tss {
		m, err := proto.Marshal(ts)
		if err != nil {
			log.Fatal(err)
		}
		b = protowire.AppendTag(b, 1, protowire.BytesType)
		b = protowire.AppendBytes(b, m)
	}
	post(url, "application/x-protobuf", snappy.Encode(nil, b),
		map[string]string{"Content-Encoding": "snappy", "X-Prometheus-Remote-Write-Version": "0.1.0"})
}

// vmRanges are the vmrange buckets of the VictoriaMetrics/metrics library.
func vmRanges() []string {
	out := []string{fmt.Sprintf("0...%.3e", math.Pow10(-9))}
	mult := math.Pow(10, 1.0/18)
	v := math.Pow10(-9)
	start := fmt.Sprintf("%.3e", v)
	for range 27 * 18 {
		v *= mult
		end := fmt.Sprintf("%.3e", v)
		out = append(out, start+"..."+end)
		start = end
	}
	return append(out, fmt.Sprintf("%.3e...+Inf", math.Pow10(18)))
}

func main() {
	var writeURLs multi
	flag.Var(&writeURLs, "write-url", "remote write URL (repeatable), e.g. http://localhost:8428/api/v1/write")
	importURL := flag.String("import-url", "", "VictoriaMetrics /api/v1/import URL for the VictoriaMetrics-layout histogram")
	startS := flag.String("start", "", "first sample (RFC3339)")
	endS := flag.String("end", "", "end, exclusive (RFC3339)")
	interval := flag.Duration("interval", 15*time.Second, "sample interval")
	flag.Parse()
	start, err := time.Parse(time.RFC3339, *startS)
	if err != nil {
		log.Fatal(err)
	}
	end, err := time.Parse(time.RFC3339, *endS)
	if err != nil {
		log.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(42, 42))
	api := &hist{labels: []string{"__name__", "e2e_request_duration_seconds", "service", "api"}, schema: 3, zt: math.Ldexp(1, -128)}
	worker := &hist{labels: []string{"__name__", "e2e_request_duration_seconds", "service", "worker"}, schema: 0, zt: 0.001}
	payload := &hist{labels: []string{"__name__", "e2e_payload_bytes", "service", "api"}, schema: 5, zt: math.Ldexp(1, -128)}
	hs := []*hist{api, worker, payload}
	for _, h := range hs {
		h.reset()
	}
	ranges := vmRanges()
	vmCounts := map[int]float64{}
	vmSum := 0.0
	type vmSeries struct {
		ts []int64
		vs []float64
	}
	vmOut := map[string]*vmSeries{}
	addVM := func(key string, t int64, v float64) {
		s := vmOut[key]
		if s == nil {
			s = &vmSeries{}
			vmOut[key] = s
		}
		s.ts, s.vs = append(s.ts, t), append(s.vs, v)
	}

	step := interval.Milliseconds()
	batch := map[*hist][]*promcopypb.Histogram{}
	flush := func() {
		var tss []*promcopypb.TimeSeries
		for _, h := range hs {
			if len(batch[h]) > 0 {
				tss = append(tss, &promcopypb.TimeSeries{Labels: protoLabels(h.labels), Histograms: batch[h]})
			}
			batch[h] = nil
		}
		for _, u := range writeURLs {
			remoteWrite(u, tss)
		}
	}
	samples := 0
	mid := start.UnixMilli() + (end.UnixMilli()-start.UnixMilli())/2
	for t := start.UnixMilli(); t < end.UnixMilli(); t += step {
		for range 10 + rng.IntN(20) {
			lat := math.Exp(rng.NormFloat64()*1.2 - 3)
			if rng.IntN(40) == 0 {
				lat = 0 // into the zero bucket
			}
			api.observe(lat)
		}
		if t%(6*3600_000) < step && t > start.UnixMilli() {
			worker.reset() // restart: counter reset
		}
		for range 5 + rng.IntN(5) {
			worker.observe(rng.NormFloat64() * 0.05) // around zero, negative too
		}
		if payload.schema == 5 && t >= mid {
			payload.reduce(2)
		}
		for range 3 {
			payload.observe(math.Exp(rng.NormFloat64()*2 + 8))
		}
		for _, h := range hs {
			batch[h] = append(batch[h], h.sample(t))
		}
		// VictoriaMetrics/metrics layout: only non-empty buckets are exposed.
		for range 5 + rng.IntN(10) {
			v := math.Exp(rng.NormFloat64()*1.5 - 2)
			i := int(math.Floor((math.Log10(v)+9)*18)) + 1
			i = max(0, min(i, len(ranges)-1))
			vmCounts[i]++
			vmSum += v
		}
		total := 0.0
		for i, c := range vmCounts {
			addVM(ranges[i], t, c)
			total += c
		}
		addVM("count", t, total)
		addVM("sum", t, vmSum)
		samples++
		if samples%240 == 0 {
			flush()
		}
	}
	flush()

	if *importURL != "" {
		var body bytes.Buffer
		enc := json.NewEncoder(&body)
		for key, s := range vmOut {
			m := map[string]string{"service": "api"}
			switch key {
			case "count", "sum":
				m["__name__"] = "e2e_vm_duration_seconds_" + key
			default:
				m["__name__"] = "e2e_vm_duration_seconds_bucket"
				m["vmrange"] = key
			}
			if err := enc.Encode(map[string]any{"metric": m, "values": s.vs, "timestamps": s.ts}); err != nil {
				log.Fatal(err)
			}
		}
		post(*importURL, "application/json", body.Bytes(), nil)
	}
	fmt.Printf("wrote %d samples per histogram, %d VictoriaMetrics-layout buckets\n", samples, len(vmOut)-2)
}
