package vm

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

// ---------------------------------------------------------------------------
// A minimal encoder for VictoriaMetrics' native format (lossless only).

func zz(v int64) uint64 { return uint64((v << 1) ^ (v >> 63)) }

func appendVarint(dst []byte, v int64) []byte { return binary.AppendUvarint(dst, zz(v)) }

func marshalTag(dst []byte, s string) []byte {
	for _, c := range []byte(s) {
		if c <= 2 {
			dst = append(dst, 0, '0'+c)
			continue
		}
		dst = append(dst, c)
	}
	return append(dst, 1)
}

func testMetricName(name string, kv ...string) []byte {
	b := marshalTag(nil, name)
	for i := 0; i < len(kv); i += 2 {
		b = marshalTag(marshalTag(b, kv[i]), kv[i+1])
	}
	return b
}

var testZstd, _ = zstd.NewWriter(nil)

func encodeInts(mt byte, a []int64) (data []byte, first int64) {
	first = a[0]
	switch mt {
	case mtConst:
		return nil, first
	case mtDeltaConst:
		return appendVarint(nil, a[1]-a[0]), first
	case mtNearestDelta, mtZSTDNearestDelta:
		for i := 1; i < len(a); i++ {
			data = appendVarint(data, a[i]-a[i-1])
		}
	case mtNearestDelta2, mtZSTDNearestDelta2:
		d1 := a[1] - a[0]
		data = appendVarint(data, d1)
		for i := 2; i < len(a); i++ {
			d := a[i] - a[i-1]
			data = appendVarint(data, d-d1)
			d1 = d
		}
	}
	if mt == mtZSTDNearestDelta || mt == mtZSTDNearestDelta2 {
		data = testZstd.EncodeAll(data, nil)
	}
	return data, first
}

func testBlock(ts, mantissas []int64, scale int64, tsType, valType byte) []byte {
	tsData, firstTs := encodeInts(tsType, ts)
	valData, firstVal := encodeInts(valType, mantissas)
	b := appendVarint(nil, firstTs)
	b = appendVarint(b, ts[len(ts)-1])
	b = appendVarint(b, firstVal)
	b = binary.AppendUvarint(b, uint64(len(ts)))
	b = appendVarint(b, scale)
	b = append(b, tsType, valType, 64)
	b = binary.AppendUvarint(b, uint64(len(tsData)))
	b = append(b, tsData...)
	b = binary.AppendUvarint(b, uint64(len(valData)))
	return append(b, valData...)
}

func testStream(start, end int64, blocks ...[2][]byte) []byte {
	b := binary.BigEndian.AppendUint64(nil, zz(start))
	b = binary.BigEndian.AppendUint64(b, zz(end))
	for _, blk := range blocks {
		b = binary.BigEndian.AppendUint32(b, uint32(len(blk[0])))
		b = append(b, blk[0]...)
		b = binary.BigEndian.AppendUint32(b, uint32(len(blk[1])))
		b = append(b, blk[1]...)
	}
	return b
}

type gotSeries struct {
	lbls string
	ts   []int64
	vs   []float64
}

func decodeAll(t *testing.T, stream []byte) ([]gotSeries, error) {
	t.Helper()
	d, err := newNativeDecoder()
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	var out []gotSeries
	err = d.decodeStream(context.Background(), bytes.NewReader(stream), func(s *Series) error {
		out = append(out, gotSeries{s.Labels.String(), slices.Clone(s.Timestamps), slices.Clone(s.Values)})
		return nil
	})
	return out, err
}

// ---------------------------------------------------------------------------

func TestNativeDecodeMarshalTypes(t *testing.T) {
	ts := []int64{1000, 2000, 3000, 4000, 5007, 6001}
	mant := []int64{5, -12, 7, 7, 1 << 40, -3}
	types := []byte{mtZSTDNearestDelta2, mtZSTDNearestDelta, mtNearestDelta2, mtNearestDelta}
	{
		var blocks [][2][]byte
		var want []gotSeries
		for i, tt := range types {
			for _, vt := range types {
				name := testMetricName("m", "job", fmt.Sprintf("t%d", tt), "v", fmt.Sprintf("%d", vt))
				scale := int64(i - 1) // -1, 0, 1, 2
				blocks = append(blocks, [2][]byte{name, testBlock(ts, mant, scale, tt, vt)})
				vs := make([]float64, len(mant))
				for j, m := range mant {
					vs[j] = float64(m) * math.Pow10(int(scale))
					if scale < 0 {
						vs[j] = float64(m) / math.Pow10(int(-scale))
					}
				}
				want = append(want, gotSeries{labels.FromStrings("__name__", "m", "job", fmt.Sprintf("t%d", tt), "v", fmt.Sprintf("%d", vt)).String(), ts, vs})
			}
		}
		// Const and delta-const (VictoriaMetrics uses them for constant values and fixed scrape intervals).
		cts := []int64{0, 30000, 60000, 90000}
		blocks = append(blocks, [2][]byte{testMetricName("c"), testBlock(cts, []int64{42, 42, 42, 42}, -1, mtDeltaConst, mtConst)})
		want = append(want, gotSeries{`{__name__="c"}`, cts, []float64{4.2, 4.2, 4.2, 4.2}})

		got, err := decodeAll(t, testStream(0, 10000, blocks...))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("%d series, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i].lbls != want[i].lbls || !slices.Equal(got[i].ts, want[i].ts) || !slices.Equal(got[i].vs, want[i].vs) {
				t.Fatalf("series %d:\n got  %+v\n want %+v", i, got[i], want[i])
			}
		}
	}
}

func TestNativeDecodeLabelsAndSpecialValues(t *testing.T) {
	name := testMetricName("m\x01x", "a\x02b", "v\x00\x01\x02w", "empty", "", "Zone", "z")
	mant := []int64{decInfPos, 3, decInfNeg, 1<<63 - 2, 15}
	ts := []int64{1, 2, 3, 4, 5}
	got, err := decodeAll(t, testStream(0, 10, [2][]byte{name, testBlock(ts, mant, -1, mtNearestDelta, mtNearestDelta)}))
	if err != nil {
		t.Fatal(err)
	}
	// Empty values are dropped (like a missing label); "Zone" sorts before "__name__".
	if want := labels.FromStrings("__name__", "m\x01x", "a\x02b", "v\x00\x01\x02w", "Zone", "z").String(); got[0].lbls != want {
		t.Fatalf("labels %s, want %s", got[0].lbls, want)
	}
	vs := got[0].vs
	if !math.IsInf(vs[0], 1) || vs[1] != 0.3 || !math.IsInf(vs[2], -1) || !value.IsStaleNaN(vs[3]) || vs[4] != 1.5 {
		t.Fatalf("values %v", vs)
	}
}

func TestNativeDecodeUnsortedBlock(t *testing.T) {
	// Duplicate timestamps inside a block (VictoriaMetrics keeps them) are resolved.
	ts := []int64{10, 20, 20, 30}
	got, err := decodeAll(t, testStream(0, 100, [2][]byte{testMetricName("m"), testBlock(ts, []int64{1, 2, 5, 3}, 0, mtNearestDelta, mtNearestDelta)}))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got[0].ts, []int64{10, 20, 30}) || !slices.Equal(got[0].vs, []float64{1, 5, 3}) {
		t.Fatalf("got %+v", got[0])
	}
}

func TestNativeDecodeRejectsBadStreams(t *testing.T) {
	ok := [2][]byte{testMetricName("m"), testBlock([]int64{1, 2, 3}, []int64{1, 2, 3}, 0, mtNearestDelta2, mtNearestDelta2)}
	good := testStream(0, 10, ok, ok)
	for name, stream := range map[string][]byte{
		// (cut streams are network errors, the others format errors)
		"empty":            nil,
		"header only half": good[:8],
		"cut in a length":  good[:len(good)-len(ok[1])-6],
		"cut in a block":   good[:len(good)-3],
		"error text after": append(slices.Clone(good), "cannot export: timeout exceeded"...),
		"unknown type":     testStream(0, 10, [2][]byte{ok[0], func() []byte { b := slices.Clone(ok[1]); b[bytes.IndexByte(b, 64)-2] = 9; return b }()}),
		"bad tag escape":   testStream(0, 10, [2][]byte{[]byte("m\x00\x09\x01"), ok[1]}),
		"trailing bytes":   testStream(0, 10, [2][]byte{ok[0], append(slices.Clone(ok[1]), 0)}),
		"rows mismatch":    testStream(0, 10, [2][]byte{ok[0], testBlock([]int64{1, 2, 3}, []int64{1, 2}, 0, mtNearestDelta, mtNearestDelta)}),
	} {
		_, err := decodeAll(t, stream)
		switch cut := strings.HasPrefix(name, "cut") || name == "header only half"; {
		case err == nil:
			t.Errorf("%s: no error", name)
		case errors.Is(err, ErrNativeFormat) == cut:
			t.Errorf("%s: format error %v: %v", name, !cut, err)
		}
	}
	if got, err := decodeAll(t, good); err != nil || len(got) != 2 {
		t.Fatalf("good stream: %v %d", err, len(got))
	}
}

func TestExportNativeChecksContentType(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html>proxy login</html>"))
	}))
	defer srv.Close()
	c, err := New(srv.URL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ExportNative(context.Background(), []string{AllSeriesSelector}, 0, 1, func(*Series) error { return nil }); !errors.Is(err, ErrNativeFormat) || !strings.Contains(err.Error(), "content type") {
		t.Fatalf("got %v", err)
	}
}

// Decoders and read buffers are pooled: concurrent exports, and exports after
// one that stopped half-way, must not see each other's state.
func TestExportNativePooledDecoders(t *testing.T) {
	streams, want := map[string][]byte{}, map[string][]gotSeries{}
	for i := range 6 {
		key := fmt.Sprint(i)
		var blocks [][2][]byte
		for j := range 1 + 40*i {
			ts := []int64{int64(1000 * j), int64(1000*j + 500), int64(1000*j + 700)}
			mant := []int64{int64(i), int64(j), int64(i + j)}
			blocks = append(blocks, [2][]byte{testMetricName("m", "stream", key, "series", fmt.Sprint(j)), testBlock(ts, mant, 0, mtZSTDNearestDelta2, mtZSTDNearestDelta)})
			want[key] = append(want[key], gotSeries{
				labels.FromStrings("__name__", "m", "stream", key, "series", fmt.Sprint(j)).String(),
				ts, []float64{float64(i), float64(j), float64(i + j)},
			})
		}
		streams[key] = testStream(0, 1<<40, blocks...)
		streams["cut"+key] = streams[key][:len(streams[key])-5]
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		w.Header().Set("Content-Type", nativeContentType)
		_, _ = w.Write(streams[r.Form.Get("match[]")])
	}))
	defer srv.Close()
	c, err := New(srv.URL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	errStop := errors.New("stop")
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			rnd := rand.New(rand.NewSource(int64(g)))
			for range 30 {
				key := fmt.Sprint(rnd.Intn(6))
				var got []gotSeries
				switch rnd.Intn(4) {
				case 0: // the caller stops after the first series
					err := c.ExportNative(context.Background(), []string{key}, 0, 1, func(*Series) error { return errStop })
					if !errors.Is(err, errStop) {
						t.Errorf("stopped export %s: %v", key, err)
					}
				case 1: // the stream is cut off
					if err := c.ExportNative(context.Background(), []string{"cut" + key}, 0, 1, func(*Series) error { return nil }); err == nil {
						t.Errorf("cut export %s: no error", key)
					}
				default:
					err := c.ExportNative(context.Background(), []string{key}, 0, 1, func(s *Series) error {
						got = append(got, gotSeries{s.Labels.String(), slices.Clone(s.Timestamps), slices.Clone(s.Values)})
						return nil
					})
					if err != nil {
						t.Errorf("export %s: %v", key, err)
					} else if !reflect.DeepEqual(got, want[key]) {
						t.Errorf("export %s: got %+v, want %+v", key, got, want[key])
					}
				}
			}
		})
	}
	wg.Wait()
}

// ---------------------------------------------------------------------------

// TestNativeMatchesJSONLive imports awkward data into a real VictoriaMetrics and
// checks that both export formats return the same series and bit-identical
// samples. test/e2e-smoke.sh runs it; set VMBRIDGE_TEST_VM_URL (as for --vm.url),
// VMBRIDGE_TEST_IMPORT_URL (/api/v1/import of single-node or vminsert) and
// optionally VMBRIDGE_TEST_FLUSH_URL (single-node /internal/force_flush).
func TestNativeMatchesJSONLive(t *testing.T) {
	vmURL, importURL, flushURL := os.Getenv("VMBRIDGE_TEST_VM_URL"), os.Getenv("VMBRIDGE_TEST_IMPORT_URL"), os.Getenv("VMBRIDGE_TEST_FLUSH_URL")
	if vmURL == "" || importURL == "" {
		t.Skip("set VMBRIDGE_TEST_VM_URL and VMBRIDGE_TEST_IMPORT_URL to run against VictoriaMetrics")
	}
	ctx := context.Background()
	// 30h back: outside the smoke test's backfill (its block must hold only its own series).
	end := time.Now().Add(-30 * time.Hour).Truncate(time.Minute).UnixMilli()
	start := end - 2*3600*1000
	run := fmt.Sprint(time.Now().UnixNano())
	rng := rand.New(rand.NewSource(1))

	type line struct {
		labels map[string]string
		ts     []int64
		vs     []string
	}
	var lines []line
	add := func(kind string, step int64, n int, val func(i int) string, extra ...string) {
		l := line{labels: map[string]string{"__name__": "vmbridge_native_test", "run": run, "kind": kind}}
		for i := 0; i < len(extra); i += 2 {
			l.labels[extra[i]] = extra[i+1]
		}
		for i := range n {
			l.ts = append(l.ts, start+int64(i)*step)
			l.vs = append(l.vs, val(i))
		}
		lines = append(lines, l)
	}
	for i := range 40 {
		add("random", 30_000, 240, func(int) string {
			return fmt.Sprint(rng.NormFloat64() * math.Pow10(rng.Intn(40)-20))
		}, "i", fmt.Sprint(i))
	}
	add("big", 700, 10_000, func(int) string { return fmt.Sprint(rng.Float64() * 1e6) }) // more than one storage block
	add("const", 30_000, 240, func(int) string { return "42.5" })
	add("zeros", 30_000, 240, func(int) string { return "0" })
	add("ones", 15_000, 480, func(int) string { return "1" })
	add("counter", 30_000, 240, func(i int) string { return fmt.Sprint(i * 7) })
	decimals := []string{"0.1", "1.5e-7", "123456.789", "1e300", "-2.5e-300", "9007199254740993", "-0.000001", "3.141592653589793"}
	add("decimals", 30_000, 240, func(i int) string { return decimals[i%len(decimals)] })
	// (VictoriaMetrics drops NaN on import; staleness markers come from scrapes and remote write.)
	specials := []string{"1", `"Inf"`, `"-Inf"`, "2.5"}
	add("specials", 30_000, 240, func(i int) string { return specials[i%len(specials)] })
	add("escapes", 30_000, 240, func(i int) string { return fmt.Sprint(i) }, "label", "a\x01b\x02c")
	irr := int64(0)
	add("irregular", 1, 500, func(int) string { return fmt.Sprint(rng.Int63n(1000)) })
	for j := range lines[len(lines)-1].ts { // random gaps of 1ms..28s (stays in the window)
		lines[len(lines)-1].ts[j] = start + irr
		irr += 1 + rng.Int63n(28_000)
	}

	// Import in two halves (flushed in between) so series span several parts.
	post := func(half int) {
		var b strings.Builder
		for _, l := range lines {
			n := len(l.ts) / 2
			ts, vs := l.ts[:n], l.vs[:n]
			if half == 1 {
				ts, vs = l.ts[n:], l.vs[n:]
			}
			metric, _ := json.Marshal(l.labels)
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
	post(0)
	post(1)

	c, err := New(vmURL, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	sel := []string{fmt.Sprintf(`{__name__="vmbridge_native_test", run=%q}`, run)}
	collect := func(export func(context.Context, []string, int64, int64, func(*Series) error) error) (map[string]*Series, int) {
		m := map[string]*Series{}
		frags := 0
		if err := export(ctx, sel, start, end, func(s *Series) error {
			frags++
			k := s.Labels.String()
			x := m[k]
			if x == nil {
				x = &Series{Labels: s.Labels}
				m[k] = x
			}
			for i, t := range s.Timestamps {
				if t >= start && t <= end {
					x.Timestamps = append(x.Timestamps, t)
					x.Values = append(x.Values, s.Values[i])
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for _, x := range m {
			sortDedup(x)
		}
		return m, frags
	}
	wantSamples := 0
	for _, l := range lines {
		wantSamples += len(l.ts)
	}
	var js, ns map[string]*Series
	var jf, nf int
	deadline := time.Now().Add(90 * time.Second)
	for {
		js, jf = collect(c.ExportFragments)
		n := 0
		for _, s := range js {
			n += len(s.Timestamps)
		}
		if len(js) == len(lines) && n == wantSamples {
			break
		}
		if time.Now().After(deadline) {
			for _, l := range lines {
				got := 0
				if s := js[labels.FromMap(l.labels).String()]; s != nil {
					got = len(s.Timestamps)
				}
				if got != len(l.ts) {
					t.Logf("kind=%s: %d samples, want %d", l.labels["kind"], got, len(l.ts))
				}
			}
			t.Fatalf("VictoriaMetrics has %d series with %d samples, want %d with %d", len(js), n, len(lines), wantSamples)
		}
		time.Sleep(time.Second)
	}
	ns, nf = collect(c.ExportNative)
	t.Logf("%d series, %d samples; fragments: json %d, native %d", len(js), wantSamples, jf, nf)
	if len(ns) != len(js) {
		t.Fatalf("native: %d series, json %d", len(ns), len(js))
	}
	for k, j := range js {
		n := ns[k]
		switch {
		case n == nil:
			t.Fatalf("series %s missing in the native export", k)
		case !slices.Equal(n.Timestamps, j.Timestamps):
			t.Fatalf("series %s: timestamps differ", k)
		}
		for i := range j.Values {
			if a, b := math.Float64bits(j.Values[i]), math.Float64bits(n.Values[i]); a != b {
				t.Fatalf("series %s at %d: json %v (%x), native %v (%x)", k, j.Timestamps[i], j.Values[i], a, n.Values[i], b)
			}
		}
	}
}
