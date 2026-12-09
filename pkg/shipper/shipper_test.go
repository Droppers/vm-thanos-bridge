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
	"sync/atomic"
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

// fakeVM serves one series with a sample every 30s for any requested range and
// counts export requests (one per block build with a single export shard).
func fakeVM(t *testing.T) (*vm.Client, *atomic.Int64) {
	t.Helper()
	var exports atomic.Int64
	return fakeVMWith(t, &exports, nil), &exports
}

// fakeVMWith serves JSON exports of one series; extra can take over requests.
func fakeVMWith(t *testing.T, exports *atomic.Int64, extra func(http.ResponseWriter, *http.Request) bool) *vm.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if extra != nil && extra(w, r) {
			return
		}
		switch r.URL.Path {
		case "/api/v1/series/count":
			_, _ = io.WriteString(w, `{"status":"success","data":[10]}`)
		case "/api/v1/export":
			exports.Add(1)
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

// faultyBucket injects failures.
type faultyBucket struct {
	objstore.Bucket
	mu sync.Mutex
	// lostMetaResponses: number of meta.json uploads that are stored but reported as failed.
	lostMetaResponses int
	// failChunkUploads: number of chunk uploads that fail (not stored).
	failChunkUploads int
	// failExists: number of Exists calls that fail.
	failExists int
	// uploads counts upload attempts of meta.json/chunks.
	chunkUploads int
	// failIndexUploads: number of index uploads that fail (not stored).
	failIndexUploads int
	// uploads counts upload attempts per object name.
	uploads map[string]int
	// hold, if set, runs before an upload (without the lock) and can block it.
	hold func(ctx context.Context, name string) error
}

func (b *faultyBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.mu.Lock()
	hold := b.hold
	b.mu.Unlock()
	if hold != nil {
		if err := hold(ctx, name); err != nil {
			return err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.uploads == nil {
		b.uploads = map[string]int{}
	}
	b.uploads[name]++
	if strings.HasSuffix(name, "/index") && b.failIndexUploads > 0 {
		b.failIndexUploads--
		return errors.New("injected index upload failure")
	}
	if strings.HasSuffix(name, "/meta.json") && b.lostMetaResponses > 0 {
		b.lostMetaResponses--
		if err := b.Bucket.Upload(ctx, name, r, opts...); err != nil {
			return err
		}
		return errors.New("connection reset (response lost)")
	}
	if strings.Contains(name, "/chunks/") {
		b.chunkUploads++
		if b.failChunkUploads > 0 {
			b.failChunkUploads--
			return errors.New("injected chunk upload failure")
		}
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func (b *faultyBucket) Exists(ctx context.Context, name string) (bool, error) {
	b.mu.Lock()
	if b.failExists > 0 {
		b.failExists--
		b.mu.Unlock()
		return false, errors.New("injected exists failure")
	}
	b.mu.Unlock()
	return b.Bucket.Exists(ctx, name)
}

func (b *faultyBucket) set(fn func()) { b.mu.Lock(); fn(); b.mu.Unlock() }

func (b *faultyBucket) uploadCount(name string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.uploads[name]
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

var ext = labels.FromStrings("prometheus_replica", "vm-0")

func newShipper(t *testing.T, dir string, bkt objstore.Bucket, c *clock, mods ...func(*Options)) (*Shipper, *atomic.Int64) {
	t.Helper()
	vmc, exports := fakeVM(t)
	opts := Options{
		BlockDuration: 2 * time.Hour, UploadDelay: 30 * time.Minute, MaxCatchUp: 44 * time.Hour,
		Retention: 48 * time.Hour, HandoffGrace: 30 * time.Minute, InitialBackfill: 6 * time.Hour,
		Interval: time.Minute, Dir: dir, ExternalLabels: ext, ReplicaLabels: []string{"prometheus_replica"},
		ScanBucket: true, Now: c.now,
	}
	for _, m := range mods {
		m(&opts)
	}
	s, err := New(log.NewNopLogger(), vmc, bkt, opts, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return s, exports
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

func assertOneBlockPerWindow(t *testing.T, bkt objstore.Bucket, want int) {
	t.Helper()
	got := blocks(t, bkt)
	if len(got) != want {
		t.Fatalf("want %d windows in the bucket, got %d: %v", want, len(got), got)
	}
	for w, ids := range got {
		if len(ids) != 1 {
			t.Fatalf("window %s has %d blocks: %v", time.UnixMilli(w).UTC(), len(ids), ids)
		}
	}
}

func objects(t *testing.T, bkt objstore.Bucket, prefix string) int {
	n := 0
	_ = bkt.Iter(context.Background(), prefix, func(string) error { n++; return nil }, objstore.WithRecursiveIter())
	return n
}

func prepare(t *testing.T, s *Shipper) {
	t.Helper()
	if err := s.Prepare(context.Background()); err != nil {
		t.Fatal(err)
	}
}

var (
	t0  = time.Date(2026, 12, 7, 12, 40, 0, 0, time.UTC) // windows 06:00, 08:00, 10:00 are shippable
	w06 = time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC).UnixMilli()
	w08 = w06 + 2*hour
	w10 = w06 + 4*hour
)

func TestShipsEachClosedWindowOnce(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	s, exports := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
	for i := 0; i < 3; i++ {
		if err := s.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	assertOneBlockPerWindow(t, bkt, 3)
	if exports.Load() != 3 {
		t.Fatalf("want 3 window exports, got %d", exports.Load())
	}
}

func TestNativeExportFallsBackToJSON(t *testing.T) {
	// The fake VictoriaMetrics has no native export (404): the first window is
	// built again with JSON right away, and JSON is used from then on.
	for _, body := range []string{"", "not a native export"} {
		bkt := objstore.NewInMemBucket()
		var native atomic.Int64
		s, exports := newShipper(t, t.TempDir(), bkt, &clock{t0}, func(o *Options) { o.ExportFormat = vm.FormatNative })
		if body != "" { // a 200 with something else instead
			s.vm = fakeVMWith(t, exports, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/api/v1/export/native" {
					return false
				}
				native.Add(1)
				_, _ = io.WriteString(w, body)
				return true
			})
		}
		prepare(t, s)
		if err := s.Sync(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertOneBlockPerWindow(t, bkt, 3)
		if n := testutil.ToFloat64(s.nativeFallbacks); n != 1 || exports.Load() != 3 || native.Load() > 1 {
			t.Fatalf("body %q: %v fallbacks, %d JSON exports, %d native exports", body, n, exports.Load(), native.Load())
		}
	}
}

func TestLostUploadResponseDoesNotDuplicate(t *testing.T) {
	bkt := &faultyBucket{Bucket: objstore.NewInMemBucket(), lostMetaResponses: 1}
	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
	if err := s.Sync(context.Background()); err != nil {
		t.Fatalf("a lost response for a complete upload must not fail the window: %v", err)
	}
	assertOneBlockPerWindow(t, bkt, 3)
	if got := testutil.ToFloat64(s.windows.WithLabelValues("uploaded")); got != 3 {
		t.Fatalf("uploaded=%v", got)
	}
}

// Reviewer finding: a stored meta.json whose response is lost, followed by a
// failed existence check, used to make the next sync build a second block.
func TestUncertainUploadOutcomeIsResolvedBeforeRetry(t *testing.T) {
	ctx := context.Background()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			dir := t.TempDir()
			bkt := &faultyBucket{Bucket: objstore.NewInMemBucket(), lostMetaResponses: 1, failExists: 1}
			c := &clock{t0}
			s, exports := newShipper(t, dir, bkt, c)
			prepare(t, s)
			if err := s.Sync(ctx); err == nil {
				t.Fatal("expected the uncertain upload to fail the round")
			}
			if len(s.st.Inflight) != 1 {
				t.Fatalf("in-flight entry must be kept while the outcome is unknown: %v", s.st.Inflight)
			}
			c.t = c.t.Add(5 * time.Minute)
			if restart {
				s, _ = newShipper(t, dir, bkt, c) // kept block is lost; must reconcile, not rebuild
				// Sync without Prepare: the per-window path must resolve the entry itself.
			}
			if err := s.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			assertOneBlockPerWindow(t, bkt, 3)
			if !restart && exports.Load() != 3 {
				t.Fatalf("the kept block must be re-uploaded, not rebuilt: %d exports", exports.Load())
			}
			if len(s.st.Inflight) != 0 {
				t.Fatalf("in-flight not cleared: %v", s.st.Inflight)
			}
		})
	}
}

func TestFailedUploadRetriesSameBlock(t *testing.T) {
	ctx := context.Background()
	inner := objstore.NewInMemBucket()
	bkt := &faultyBucket{Bucket: inner, failChunkUploads: 1}
	c := &clock{t0}
	s, exports := newShipper(t, t.TempDir(), bkt, c)
	prepare(t, s)
	if err := s.Sync(ctx); err == nil {
		t.Fatal("expected the first window to fail")
	}
	if len(blocks(t, inner)) != 0 {
		t.Fatal("a bucket error must stop the round; newer windows would fail the same way")
	}
	id := s.st.Inflight[key(w06)]
	if id == "" {
		t.Fatal("in-flight entry must be kept for the retry")
	}
	if err := s.Sync(ctx); err != nil || len(blocks(t, inner)) != 0 {
		t.Fatalf("nothing may be built or uploaded during the object storage backoff: %v %v", err, blocks(t, inner))
	}
	c.t = c.t.Add(2 * time.Minute)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	assertOneBlockPerWindow(t, inner, 3)
	if got := blocks(t, inner)[w06][0]; got != id {
		t.Fatalf("retry must upload the same block: got %s, want %s", got, id)
	}
	if exports.Load() != 3 {
		t.Fatalf("no window may be rebuilt: %d exports", exports.Load())
	}
	complete := map[string]bool{}
	for _, ids := range blocks(t, inner) {
		complete[ids[0]] = true
	}
	for name := range inner.Objects() {
		if !complete[strings.SplitN(name, "/", 2)[0]] {
			t.Fatalf("partial object left behind: %s", name)
		}
	}
}

func TestBucketOutageBacksOffWithoutRebuilding(t *testing.T) {
	ctx := context.Background()
	bkt := &faultyBucket{Bucket: objstore.NewInMemBucket(), failChunkUploads: 1 << 30}
	c := &clock{t0}
	s, exports := newShipper(t, t.TempDir(), bkt, c)
	prepare(t, s)
	var tries []int
	for i := 0; i < 40; i++ { // 40 minutes of syncs, one per minute
		_ = s.Sync(ctx)
		bkt.mu.Lock()
		tries = append(tries, bkt.chunkUploads)
		bkt.mu.Unlock()
		c.t = c.t.Add(time.Minute)
	}
	if exports.Load() != 1 {
		t.Fatalf("only the oldest window may be built during an outage, got %d exports", exports.Load())
	}
	if n := tries[len(tries)-1]; n > 6 {
		t.Fatalf("upload attempts must back off exponentially, got %d attempts in 40 minutes", n)
	}
	if age := testutil.ToFloat64(s.oldestAge); age <= 0 {
		t.Fatalf("oldest unshipped age must report the backlog, got %v", age)
	}
	bkt.set(func() { bkt.failChunkUploads = 0 })
	c.t = c.t.Add(time.Hour)
	for i := 0; i < 3; i++ {
		if err := s.Sync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	got := blocks(t, bkt)
	for w, ids := range got {
		if len(ids) != 1 {
			t.Fatalf("window %s has %d blocks", time.UnixMilli(w).UTC(), len(ids))
		}
	}
	if int(exports.Load()) != len(got) {
		t.Fatalf("each window must be built exactly once: %d exports for %d windows", exports.Load(), len(got))
	}
	if age := testutil.ToFloat64(s.oldestAge); age > (30 * time.Minute).Seconds() {
		t.Fatalf("after recovery only the window still within its upload delay may be pending, age %v", age)
	}
}

func TestCrashDuringUploadIsReconciled(t *testing.T) {
	dir := t.TempDir()
	inner := objstore.NewInMemBucket()
	c := &clock{t0}
	ctx := context.Background()

	s1, _ := newShipper(t, dir, inner, c)
	prepare(t, s1)
	if err := s1.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	_, id := s1.WindowStatus(w10)
	// Simulate: state saved with the ULID in flight, window not yet marked.
	_ = s1.update(func(st *state) {
		delete(st.Windows, key(w10))
		st.Inflight[key(w10)] = id
	})
	// And a partial upload in flight for another window, whose complete block is gone.
	partial := ulid.MustNew(ulid.Now(), rand.Reader).String()
	_ = inner.Upload(ctx, partial+"/index", bytes.NewReader([]byte("x")))
	_ = s1.update(func(st *state) {
		delete(st.Windows, key(w08))
		st.Inflight[key(w08)] = partial
	})
	for _, id := range blocks(t, inner)[w08] {
		_ = inner.Delete(ctx, id+"/meta.json")
	}
	// Leftover local block dir from the crash.
	orphan := filepath.Join(dir, ulid.MustNew(ulid.Now(), rand.Reader).String())
	_ = os.MkdirAll(filepath.Join(orphan, "chunks"), 0o755)

	s2, _ := newShipper(t, dir, inner, c) // restart
	prepare(t, s2)
	if st, got := s2.WindowStatus(w10); st != statusUploaded || got != id {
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
	if len(blocks(t, inner)[w10]) != 1 || len(blocks(t, inner)[w08]) != 1 {
		t.Fatalf("want exactly one block per window: %v", blocks(t, inner))
	}
}

// interruptFirstUpload ships with a bucket that fails the first index upload,
// so the oldest window (06:00) is left with its chunks stored, no meta.json,
// and the block kept locally. It returns the block's ULID.
func interruptFirstUpload(t *testing.T, dir string, bkt *faultyBucket, c *clock) string {
	t.Helper()
	bkt.set(func() { bkt.failIndexUploads = 1 })
	s, exports := newShipper(t, dir, bkt, c)
	prepare(t, s)
	if err := s.Sync(context.Background()); err == nil {
		t.Fatal("expected the index upload to fail")
	}
	id := s.st.Inflight[key(w06)]
	if id == "" || exports.Load() != 1 {
		t.Fatalf("want the 06:00 block in flight after one build: %q, %d exports", id, exports.Load())
	}
	if got := objects(t, bkt, id+"/"); got != 1 {
		t.Fatalf("want only the chunk file of the interrupted upload in the bucket, got %d objects", got)
	}
	return id
}

func TestRestartResumesInterruptedUpload(t *testing.T) {
	dir := t.TempDir()
	inner := objstore.NewInMemBucket()
	bkt := &faultyBucket{Bucket: inner}
	c := &clock{t0}
	id := interruptFirstUpload(t, dir, bkt, c)
	chunk := id + "/chunks/000001"

	s, exports := newShipper(t, dir, bkt, c) // restart: the built block is still on disk
	prepare(t, s)
	if objects(t, inner, id+"/") != 1 {
		t.Fatal("the partial upload of a kept block must not be deleted")
	}
	if err := s.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	assertOneBlockPerWindow(t, inner, 3)
	if got := blocks(t, inner)[w06][0]; got != id {
		t.Fatalf("the kept block must be uploaded, not rebuilt: got %s, want %s", got, id)
	}
	if exports.Load() != 2 {
		t.Fatalf("only the two other windows may be built after the restart, got %d exports", exports.Load())
	}
	if n := bkt.uploadCount(chunk); n != 1 {
		t.Fatalf("the chunk file stored before the restart must not be uploaded again: %d uploads", n)
	}
	if testutil.ToFloat64(s.resumedBytes) <= 0 {
		t.Fatal("resumed bytes not counted")
	}
	if _, err := os.Stat(filepath.Join(dir, id)); !os.IsNotExist(err) {
		t.Fatal("the kept block must be removed once uploaded")
	}
	if len(s.st.Inflight) != 0 {
		t.Fatalf("in-flight not cleared: %v", s.st.Inflight)
	}
}

func TestRestartRebuildsWhenKeptBlockIsUnusable(t *testing.T) {
	for name, tc := range map[string]struct {
		damage func(t *testing.T, blockDir string)
		mods   []func(*Options)
	}{
		"external labels changed": {mods: []func(*Options){func(o *Options) {
			o.ExternalLabels = labels.FromStrings("cluster", "b", "prometheus_replica", "vm-0")
		}}},
		"local block damaged": {damage: func(t *testing.T, blockDir string) {
			if err := os.Truncate(filepath.Join(blockDir, "chunks", "000001"), 10); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			inner := objstore.NewInMemBucket()
			bkt := &faultyBucket{Bucket: inner}
			c := &clock{t0}
			id := interruptFirstUpload(t, dir, bkt, c)
			if tc.damage != nil {
				tc.damage(t, filepath.Join(dir, id))
			}

			s, exports := newShipper(t, dir, bkt, c, tc.mods...)
			prepare(t, s)
			if objects(t, inner, id+"/") != 0 {
				t.Fatal("the partial upload must be deleted when its block can't be resumed")
			}
			if _, err := os.Stat(filepath.Join(dir, id)); !os.IsNotExist(err) {
				t.Fatal("the unusable local block must be removed")
			}
			if err := s.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			assertOneBlockPerWindow(t, inner, 3)
			if blocks(t, inner)[w06][0] == id || exports.Load() != 3 {
				t.Fatalf("the window must be built again: %d exports", exports.Load())
			}
		})
	}
}

func TestShutdownLetsUploadFinish(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		finish  bool // the held upload completes during the shutdown
	}{
		{"upload completes within the timeout", time.Minute, true},
		{"timeout aborts the upload", 50 * time.Millisecond, false},
		{"no timeout aborts right away", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inner := objstore.NewInMemBucket()
			started, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			bkt := &faultyBucket{Bucket: inner}
			bkt.hold = func(ctx context.Context, name string) error {
				if !strings.HasSuffix(name, "/index") {
					return nil
				}
				first := false
				once.Do(func() { first = true; close(started) })
				if !first {
					return nil
				}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			c := &clock{t0}
			s, _ := newShipper(t, dir, bkt, c, func(o *Options) { o.ShutdownUploadTimeout = tc.timeout })
			prepare(t, s)

			ctx, cancel := context.WithCancel(context.Background())
			errc := make(chan error, 1)
			go func() { errc <- s.Sync(ctx) }()
			<-started
			cancel() // shutdown while the 06:00 block is being uploaded
			if tc.finish {
				time.Sleep(50 * time.Millisecond)
				close(release)
			}
			select {
			case <-errc:
			case <-time.After(10 * time.Second):
				t.Fatal("Sync did not return after the shutdown")
			}

			if tc.finish {
				if st, _ := s.WindowStatus(w06); st != statusUploaded || len(blocks(t, inner)) != 1 || len(s.st.Inflight) != 0 {
					t.Fatalf("the upload in progress must finish and nothing else start: status %q, blocks %v", st, blocks(t, inner))
				}
				return
			}
			id := s.st.Inflight[key(w06)]
			if id == "" || len(blocks(t, inner)) != 0 {
				t.Fatalf("the aborted upload must stay in flight and incomplete: %q %v", id, blocks(t, inner))
			}
			// The next start resumes it.
			bkt.set(func() { bkt.hold = nil })
			s2, exports := newShipper(t, dir, bkt, c)
			prepare(t, s2)
			if err := s2.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := blocks(t, inner)[w06]; len(got) != 1 || got[0] != id || exports.Load() != 2 {
				t.Fatalf("the aborted block must be resumed after the restart: %v, %d exports", got, exports.Load())
			}
		})
	}
}

// uploadMeta stores a meta.json for a block created at the given time.
func uploadMeta(t *testing.T, bkt objstore.Bucket, l map[string]string, mint, maxt int64, created time.Time, raw string) string {
	t.Helper()
	id := ulid.MustNew(ulid.Timestamp(created), rand.Reader).String()
	body := raw
	if body == "" {
		var parts []string
		for k, v := range l {
			parts = append(parts, fmt.Sprintf("%q:%q", k, v))
		}
		body = fmt.Sprintf(`{"ulid":%q,"minTime":%d,"maxTime":%d,"version":1,"compaction":{"level":3},"thanos":{"version":1,"labels":{%s},"downsample":{"resolution":0},"source":"compactor"}}`,
			id, mint, maxt, strings.Join(parts, ","))
	}
	if err := bkt.Upload(context.Background(), id+"/meta.json", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestBucketScanIsReplicaAwareAndRequiresFullCoverage(t *testing.T) {
	ctx := context.Background()
	old := t0.Add(-3 * time.Hour)
	bkt := objstore.NewInMemBucket()
	// Compacted + deduplicated blocks covering 06:00-08:00: Thanos sets prometheus_replica="deduped"
	// when no other external label is left (first hour), or removes it (second hour).
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "deduped"}, w06, w06+hour, old, "")
	uploadMeta(t, bkt, map[string]string{}, w06+hour, w08, old, "")
	// Other replica's raw block for 08:00-10:00: does not cover our data.
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vm-1"}, w08, w10, old, "")
	// Our own block covering only half of 10:00-12:00.
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vm-0"}, w10, w10+hour, old, "")

	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		w    int64
		want string
	}{{w06, statusCovered}, {w08, statusUploaded}, {w10, statusUploaded}} {
		if st, _ := s.WindowStatus(c.w); st != c.want {
			t.Errorf("window %s: status %q, want %q", time.UnixMilli(c.w).UTC(), st, c.want)
		}
	}

	// Unreadable metadata: fail closed.
	uploadMeta(t, bkt, nil, 0, 0, old, "{not json")
	s2, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	if err := s2.Prepare(ctx); err == nil {
		t.Fatal("expected the scan to fail on unreadable meta.json")
	}
}

func TestBucketScanIgnoresBlocksMarkedForDeletion(t *testing.T) {
	ctx := context.Background()
	bkt := &faultyBucket{Bucket: objstore.NewInMemBucket()}
	id := uploadMeta(t, bkt.Bucket, map[string]string{"prometheus_replica": "vm-0"}, w06, w08, t0.Add(-3*time.Hour), "")
	_ = bkt.Bucket.Upload(ctx, id+"/"+blockbuilder.DeletionMarkFilename, strings.NewReader(`{"id":"x","deletion_time":1,"version":1}`))
	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if st, _ := s.WindowStatus(w06); st != statusUploaded {
		t.Fatalf("a block marked for deletion must not count as coverage, status %q", st)
	}
	// Marker state that cannot be read fails the scan.
	bkt.set(func() { bkt.failExists = 1 })
	s2, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	if err := s2.Prepare(ctx); err == nil {
		t.Fatal("expected the scan to fail when the deletion marker cannot be checked")
	}
}

func TestCoveredWindowWaitsForHandoffGrace(t *testing.T) {
	ctx := context.Background()
	bkt := objstore.NewInMemBucket()
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vm-0"}, w06, w08, t0.Add(-3*time.Hour), "")   // long loaded
	uploadMeta(t, bkt, map[string]string{"prometheus_replica": "vm-0"}, w08, w10, t0.Add(-5*time.Minute), "") // just uploaded
	c := &clock{t0}
	s, _ := newShipper(t, t.TempDir(), bkt, c)
	prepare(t, s)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.OldestUnshipped(); got != w08 {
		t.Fatalf("a freshly covered window must still be served, oldest unshipped %s", time.UnixMilli(got).UTC())
	}
	c.t = t0.Add(31 * time.Minute)
	if got := s.OldestUnshipped(); got != w10+2*hour {
		t.Fatalf("after the grace period everything is handed off, got %s", time.UnixMilli(got).UTC())
	}
}

func TestUnusableStateIsMovedAside(t *testing.T) {
	ctx := context.Background()
	for name, content := range map[string]string{"corrupt": "{not json", "newer": `{"version":99,"floor":1,"windows":{}}`} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			bkt := objstore.NewInMemBucket()
			c := &clock{t0}
			s1, _ := newShipper(t, dir, bkt, c)
			prepare(t, s1)
			if err := s1.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "vmbridge-shipper.json"), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			c.t = t0.Add(time.Hour)
			before := blocks(t, bkt)
			s2, exports := newShipper(t, dir, bkt, c)
			if m, _ := filepath.Glob(filepath.Join(dir, "vmbridge-shipper.json.unusable-*")); len(m) != 1 {
				t.Fatalf("unusable state must be moved aside, found %v", m)
			}
			prepare(t, s2)
			if err := s2.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			// Recovery considers every window within max-catch-up: the ones already in the
			// bucket are skipped (no duplicates), missing ones are shipped once.
			after := blocks(t, bkt)
			assertOneBlockPerWindow(t, bkt, len(after))
			for w, ids := range before {
				if after[w][0] != ids[0] {
					t.Fatalf("window %s was rebuilt", time.UnixMilli(w).UTC())
				}
			}
			if int(exports.Load()) != len(after)-len(before) {
				t.Fatalf("only missing windows may be built: %d exports for %d new windows", exports.Load(), len(after)-len(before))
			}
		})
	}
}

func TestStaggeredUploadDelay(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0}, func(o *Options) { o.ExtraUploadDelay = 30 * time.Minute })
	prepare(t, s)
	if err := s.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 10:00-12:00 closed at 12:00 is due at 13:00 with the extra delay; t0 is 12:40.
	assertOneBlockPerWindow(t, bkt, 2)
}

func TestCatchUpCutoffAndHandoffGrace(t *testing.T) {
	ctx := context.Background()
	bkt := objstore.NewInMemBucket()
	c := &clock{t0}
	s, _ := newShipper(t, t.TempDir(), bkt, c)
	prepare(t, s)
	if err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	// Just uploaded: the StoreAPI must keep serving it during the hand-off grace,
	// but the data is in the bucket, so nothing counts as unshipped.
	if got := s.OldestUnshipped(); got != w06 {
		t.Fatalf("recently uploaded windows must still be served, got %s", time.UnixMilli(got).UTC())
	}
	if age := testutil.ToFloat64(s.oldestAge); age != 0 {
		t.Fatalf("uploaded windows are in the bucket, oldest unshipped age should be 0, got %v", age)
	}
	if got := testutil.ToFloat64(s.storeStart); got != float64(w06)/1000 {
		t.Fatalf("storeapi window start gauge %v", got)
	}
	c.t = t0.Add(31 * time.Minute)
	if got := s.OldestUnshipped(); got != w10+2*hour {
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
	if age := testutil.ToFloat64(s.oldestAge); age <= 0 {
		t.Fatal("abandoned windows are missing from the bucket and must show up in the age gauge")
	}
}

func TestStateWriteIsDurableAndAtomic(t *testing.T) {
	dir := t.TempDir()
	s, _ := newShipper(t, dir, objstore.NewInMemBucket(), &clock{t0})
	if err := s.update(func(st *state) { st.Floor = 42 }); err != nil {
		t.Fatal(err)
	}
	// A failing write must not advance the in-memory state.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	if err := s.update(func(st *state) { st.Floor = 43 }); err == nil {
		t.Skip("directory permissions not enforced (running as root?)")
	}
	if s.st.Floor != 42 {
		t.Fatalf("in-memory state advanced despite the failed write: floor %d", s.st.Floor)
	}
}
