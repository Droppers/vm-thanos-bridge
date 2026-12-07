package shipper

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"

	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

const hour = int64(time.Hour / time.Millisecond)

// fakeVM serves one series with a sample every 30s for any requested range.
func fakeVM(t *testing.T) *vm.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/api/v1/series/count":
			_, _ = io.WriteString(w, `{"status":"success","data":[10]}`)
		case "/api/v1/export":
			start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
			end, _ := strconv.ParseFloat(r.Form.Get("end"), 64)
			var ts, vs []string
			for t := int64(start*1000) / 30000 * 30000; t <= int64(end*1000); t += 30000 {
				if t >= int64(start*1000) {
					ts = append(ts, strconv.FormatInt(t, 10))
					vs = append(vs, "1")
				}
			}
			if len(ts) > 0 {
				fmt.Fprintf(w, `{"metric":{"__name__":"up","job":"x"},"values":[%s],"timestamps":[%s]}`+"\n", strings.Join(vs, ","), strings.Join(ts, ","))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := vm.New(srv.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// faultyBucket injects failures into uploads.
type faultyBucket struct {
	objstore.Bucket
	mu sync.Mutex
	// lostMetaResponses: number of meta.json uploads that are stored but reported as failed.
	lostMetaResponses int
	// failChunkUploads: number of chunk uploads that fail (not stored).
	failChunkUploads int
}

func (b *faultyBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if strings.HasSuffix(name, "/meta.json") && b.lostMetaResponses > 0 {
		b.lostMetaResponses--
		if err := b.Bucket.Upload(ctx, name, r, opts...); err != nil {
			return err
		}
		return errors.New("connection reset (response lost)")
	}
	if strings.Contains(name, "/chunks/") && b.failChunkUploads > 0 {
		b.failChunkUploads--
		return errors.New("injected chunk upload failure")
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

var ext = labels.FromStrings("prometheus_replica", "vmx-0")

func newShipper(t *testing.T, dir string, bkt objstore.Bucket, c *clock) (*Shipper, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	s, err := New(log.NewNopLogger(), fakeVM(t), bkt, Options{
		BlockDuration: 2 * time.Hour, UploadDelay: 30 * time.Minute, MaxCatchUp: 44 * time.Hour,
		Retention: 48 * time.Hour, HandoffGrace: 30 * time.Minute, InitialBackfill: 6 * time.Hour,
		Interval: time.Minute, Dir: dir, ExternalLabels: ext, ReplicaLabels: []string{"prometheus_replica"},
		ScanBucket: true, Now: c.now,
	}, reg)
	if err != nil {
		t.Fatal(err)
	}
	return s, reg
}

// blocks returns complete blocks (meta.json present) per window start.
func blocks(t *testing.T, bkt objstore.Bucket) map[int64][]string {
	t.Helper()
	out := map[int64][]string{}
	ctx := context.Background()
	_ = bkt.Iter(ctx, "", func(name string) error {
		id := strings.TrimSuffix(name, "/")
		rc, err := bkt.Get(ctx, path.Join(id, blockbuilder.MetaFilename))
		if err != nil {
			return nil
		}
		m, err := blockbuilder.ReadMeta(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		out[m.MinTime] = append(out[m.MinTime], id)
		return nil
	})
	return out
}

func objects(t *testing.T, bkt objstore.Bucket, prefix string) int {
	n := 0
	_ = bkt.Iter(context.Background(), prefix, func(string) error { n++; return nil }, objstore.WithRecursiveIter())
	return n
}

var t0 = time.Date(2026, 12, 7, 12, 40, 0, 0, time.UTC) // windows 06:00, 08:00, 10:00 are shippable

func TestShipsEachClosedWindowOnce(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	c := &clock{t0}
	s, _ := newShipper(t, t.TempDir(), bkt, c)
	ctx := context.Background()
	if err := s.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := s.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	got := blocks(t, bkt)
	if len(got) != 3 {
		t.Fatalf("want 3 windows, got %v", got)
	}
	for w, ids := range got {
		if len(ids) != 1 {
			t.Fatalf("window %s has %d blocks", time.UnixMilli(w).UTC(), len(ids))
		}
	}
}

func TestLostUploadResponseDoesNotDuplicate(t *testing.T) {
	bkt := &faultyBucket{Bucket: objstore.NewInMemBucket(), lostMetaResponses: 1}
	c := &clock{t0}
	s, reg := newShipper(t, t.TempDir(), bkt, c)
	ctx := context.Background()
	if err := s.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(ctx); err != nil {
		t.Fatalf("a lost response for a complete upload must not fail the window: %v", err)
	}
	_ = s.Sync(ctx)
	for w, ids := range blocks(t, bkt) {
		if len(ids) != 1 {
			t.Fatalf("window %s has %d blocks after a lost response", time.UnixMilli(w).UTC(), len(ids))
		}
	}
	if got := testutil.ToFloat64(s.windows.WithLabelValues("uploaded")); got != 3 {
		t.Fatalf("uploaded=%v", got)
	}
	_ = reg
}

func TestFailedUploadCleansPartialAndRetries(t *testing.T) {
	inner := objstore.NewInMemBucket()
	bkt := &faultyBucket{Bucket: inner, failChunkUploads: 1}
	c := &clock{t0}
	s, _ := newShipper(t, t.TempDir(), bkt, c)
	ctx := context.Background()
	if err := s.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(ctx); err == nil {
		t.Fatal("expected the first window to fail")
	}
	// No objects of incomplete blocks may remain, and nothing is in flight.
	complete := map[string]bool{}
	for _, ids := range blocks(t, inner) {
		for _, id := range ids {
			complete[id] = true
		}
	}
	if len(complete) != 2 {
		t.Fatalf("the two other windows should have shipped, got %d", len(complete))
	}
	for name := range inner.Objects() {
		if !complete[strings.SplitN(name, "/", 2)[0]] {
			t.Fatalf("partial object left behind: %s", name)
		}
	}
	if len(s.st.Inflight) != 0 {
		t.Fatalf("in-flight not cleared: %v", s.st.Inflight)
	}
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	got := blocks(t, inner)
	if len(got) != 3 {
		t.Fatalf("want 3 windows after retry, got %d", len(got))
	}
	for _, ids := range got {
		if len(ids) != 1 {
			t.Fatal("duplicate blocks after retry")
		}
	}
}

func TestCrashDuringUploadIsReconciled(t *testing.T) {
	dir := t.TempDir()
	inner := objstore.NewInMemBucket()
	c := &clock{t0}
	ctx := context.Background()

	// A complete block uploaded right before the "crash", still marked in flight.
	s1, _ := newShipper(t, dir, inner, c)
	if err := s1.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	w := floorTo(t0.UnixMilli()-30*60*1000-2*hour, 2*hour)
	_, id := s1.WindowStatus(w)
	// Simulate: state saved with the ULID in flight, window not yet marked.
	_ = s1.update(func() {
		delete(s1.st.Windows, key(w))
		s1.st.Inflight[key(w)] = id
	})
	// And an unrelated partial upload in flight for another window.
	partial := ulid.MustNew(ulid.Now(), rand.Reader).String()
	_ = inner.Upload(ctx, partial+"/index", bytes.NewReader([]byte("x")))
	w2 := w - 2*hour
	_ = s1.update(func() {
		delete(s1.st.Windows, key(w2))
		s1.st.Inflight[key(w2)] = partial
	})
	for _, id := range blocks(t, inner)[w2] { // remove w2's complete block so it must be re-shipped
		_ = inner.Delete(ctx, id+"/meta.json")
	}
	// Leftover local block dir from the crash.
	orphan := filepath.Join(dir, ulid.MustNew(ulid.Now(), rand.Reader).String())
	_ = os.MkdirAll(filepath.Join(orphan, "chunks"), 0o755)

	s2, _ := newShipper(t, dir, inner, c) // restart
	if err := s2.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if st, got := s2.WindowStatus(w); st != statusUploaded || got != id {
		t.Fatalf("complete in-flight block not recovered: %s %s", st, got)
	}
	if objects(t, inner, partial+"/") != 0 {
		t.Fatal("partial in-flight upload not deleted")
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatal("orphaned local block dir not removed")
	}
	if err := s2.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if len(blocks(t, inner)[w]) != 1 || len(blocks(t, inner)[w2]) != 1 {
		t.Fatalf("want exactly one block per window: %v", blocks(t, inner))
	}
}

func uploadMeta(t *testing.T, bkt objstore.Bucket, l map[string]string, mint, maxt int64, raw string) {
	t.Helper()
	id := ulid.MustNew(ulid.Now(), rand.Reader).String()
	body := raw
	if body == "" {
		body = fmt.Sprintf(`{"ulid":%q,"minTime":%d,"maxTime":%d,"version":1,"compaction":{"level":3},"thanos":{"version":1,"labels":%s,"downsample":{"resolution":0},"source":"compactor"}}`,
			id, mint, maxt, mustJSON(l))
	}
	if err := bkt.Upload(context.Background(), id+"/meta.json", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

func mustJSON(m map[string]string) string {
	var parts []string
	for k, v := range m {
		parts = append(parts, fmt.Sprintf("%q:%q", k, v))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func TestBucketScanIsReplicaAwareAndRequiresFullCoverage(t *testing.T) {
	ctx := context.Background()
	w06 := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC).UnixMilli()
	bkt := objstore.NewInMemBucket()
	// Compacted + deduplicated blocks covering 06:00-08:00: Thanos sets prometheus_replica="deduped"
	// when no other external label is left (first hour), or removes it (second hour).
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "deduped"}, w06, w06+hour, "")
	uploadMeta(t, bkt, map[string]string{}, w06+hour, w06+2*hour, "")
	// Other replica's raw block for 08:00-10:00: does not cover our data.
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vmx-1"}, w06+2*hour, w06+4*hour, "")
	// Our own block covering only half of 10:00-12:00.
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vmx-0"}, w06+4*hour, w06+5*hour, "")

	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	if err := s.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		w    int64
		want string
	}{{w06, statusCovered}, {w06 + 2*hour, statusUploaded}, {w06 + 4*hour, statusUploaded}} {
		if st, _ := s.WindowStatus(c.w); st != c.want {
			t.Errorf("window %s: status %q, want %q", time.UnixMilli(c.w).UTC(), st, c.want)
		}
	}

	// Unreadable metadata: fail closed.
	uploadMeta(t, bkt, nil, 0, 0, "{not json")
	s2, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	if err := s2.Prepare(ctx); err == nil {
		t.Fatal("expected the scan to fail on unreadable meta.json")
	}
}

func TestCatchUpCutoffAndHandoffGrace(t *testing.T) {
	ctx := context.Background()
	bkt := objstore.NewInMemBucket()
	c := &clock{t0}
	dir := t.TempDir()
	s, _ := newShipper(t, dir, bkt, c)
	if err := s.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	last := floorTo(t0.UnixMilli()-30*60*1000-2*hour, 2*hour)

	// Just uploaded: the StoreAPI must keep serving it during the hand-off grace.
	if got := s.OldestUnshipped(); got > floorTo(t0.UnixMilli()-6*hour, 2*hour) {
		t.Fatalf("recently uploaded windows must still count as unshipped, got %s", time.UnixMilli(got).UTC())
	}
	c.t = t0.Add(31 * time.Minute)
	if got := s.OldestUnshipped(); got != last+2*hour {
		t.Fatalf("after the grace period the oldest unshipped window should be the open one, got %s", time.UnixMilli(got).UTC())
	}

	// Outage of 46h: windows behind the 44h cutoff are abandoned (counted), but still served.
	c.t = t0.Add(46 * time.Hour)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(s.windows.WithLabelValues("abandoned")); got == 0 {
		t.Fatal("expected abandoned windows to be counted")
	}
	oldest := s.OldestUnshipped()
	if st, _ := s.WindowStatus(oldest); st != statusAbandoned {
		t.Fatalf("oldest unshipped window should be an abandoned one still in VM, got %q at %s", st, time.UnixMilli(oldest).UTC())
	}
	if oldest < c.t.UnixMilli()-48*hour-2*hour {
		t.Fatal("must not reach beyond VM retention")
	}
}
