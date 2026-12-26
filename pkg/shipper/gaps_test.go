package shipper

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"

	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// Windows that go missing: none may be skipped silently, taken for shipped, or
// uploaded over a block Compactor made in the meantime.

func day7(h, m int) time.Time { return time.Date(2026, 12, 7, h, m, 0, 0, time.UTC) }

func noBackfill(o *Options) { o.InitialBackfill = 0 }

func syncOK(t *testing.T, s *Shipper) {
	t.Helper()
	if err := s.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func wantStatus(t *testing.T, s *Shipper, w time.Time, want string) {
	t.Helper()
	if got, _ := s.WindowStatus(w.UnixMilli()); got != want {
		t.Errorf("window %s: status %q, want %q", w.Format("15:04"), got, want)
	}
}

func windowCount(s *Shipper, result string) int {
	return int(testutil.ToFloat64(s.windows.WithLabelValues(result)))
}

// emptyVM has no data, so that windows need no block builds.
func emptyVM(t *testing.T) *vm.Client {
	return fakeVMWith(t, new(atomic.Int64), func(http.ResponseWriter, *http.Request) bool { return true })
}

// failingVM fails the exports of the window starting at w while broken is set.
func failingVM(t *testing.T, w time.Time, broken *atomic.Bool) *vm.Client {
	return fakeVMWith(t, new(atomic.Int64), func(rw http.ResponseWriter, r *http.Request) bool {
		if !broken.Load() || !isWindow(r, w) {
			return false
		}
		http.Error(rw, "too many series", http.StatusUnprocessableEntity)
		return true
	})
}

func isWindow(r *http.Request, w time.Time) bool {
	start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
	return int64(start*1000) == w.UnixMilli()
}

// compactBucket replaces all blocks in [mint, maxt) by one, as Compactor does.
func compactBucket(t *testing.T, bkt objstore.Bucket, l map[string]string, mint, maxt, created time.Time) string {
	t.Helper()
	ctx := t.Context()
	var sources []string
	for w, ids := range blocks(t, bkt) {
		if w < mint.UnixMilli() || w >= maxt.UnixMilli() {
			continue
		}
		for _, id := range ids {
			sources = append(sources, strconv.Quote(id))
			if err := bkt.Iter(ctx, id, func(n string) error { return bkt.Delete(ctx, n) }, objstore.WithRecursiveIter()); err != nil {
				t.Fatal(err)
			}
		}
	}
	var ls []string
	for k, v := range l {
		ls = append(ls, strconv.Quote(k)+":"+strconv.Quote(v))
	}
	return uploadMeta(t, bkt, nil, 0, 0, created, `{"minTime":`+key(mint.UnixMilli())+`,"maxTime":`+key(maxt.UnixMilli())+
		`,"version":1,"compaction":{"level":2,"sources":[`+strings.Join(sources, ",")+`]},"thanos":{"version":1,"labels":{`+
		strings.Join(ls, ",")+`},"downsample":{"resolution":0},"source":"compactor"}}`)
}

// shipWithGap ships 08:00 to 16:00 except 10:00, whose exports fail.
func shipWithGap(t *testing.T) (dir string, bkt objstore.Bucket, c *clock, s *Shipper, broken *atomic.Bool) {
	t.Helper()
	dir, bkt, c, broken = t.TempDir(), objstore.NewInMemBucket(), &clock{day7(8, 5)}, new(atomic.Bool)
	broken.Store(true)
	s, _ = newShipper(t, dir, bkt, c, noBackfill)
	s.vm = failingVM(t, day7(10, 0), broken)
	prepare(t, s)
	c.t = day7(16, 40)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the 10:00 window to fail")
	}
	wantStatus(t, s, day7(10, 0), "")
	assertOneBlockPerWindow(t, bkt, 3)
	return dir, bkt, c, s, broken
}

func TestWindowMissingFromCompactedBlockIsAbandoned(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run("restart="+strconv.FormatBool(restart), func(t *testing.T) {
			dir, bkt, c, s, broken := shipWithGap(t)
			compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(17, 0))
			broken.Store(false)
			c.t = day7(18, 0)
			if restart {
				s, _ = newShipper(t, dir, bkt, c, noBackfill)
				prepare(t, s)
			}
			syncOK(t, s)
			wantStatus(t, s, day7(10, 0), statusAbandoned)
			if n := len(blocks(t, bkt)); n != 1 {
				t.Errorf("%d blocks in the bucket, want only the compacted one: Compactor halts on overlaps", n)
			}
			if windowCount(s, "abandoned") != 1 || testutil.ToFloat64(s.oldestAge) != (6*time.Hour).Seconds() {
				t.Errorf("the gap must show up in the metrics: abandoned=%d age=%v", windowCount(s, "abandoned"), testutil.ToFloat64(s.oldestAge))
			}
			if got := s.OldestUnshipped(); got != day7(10, 0).UnixMilli() {
				t.Errorf("the missing window must stay queryable, StoreAPI starts at %s", time.UnixMilli(got).UTC())
			}
		})
	}
}

// Compactor can finish while a late block is being built.
func TestCompactionDuringLateBuildIsNoticed(t *testing.T) {
	_, bkt, c, s, _ := shipWithGap(t)
	c.t = day7(19, 0)
	var once atomic.Bool
	s.vm = fakeVMWith(t, new(atomic.Int64), func(http.ResponseWriter, *http.Request) bool {
		if once.CompareAndSwap(false, true) {
			compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(19, 0))
			c.t = c.t.Add(2 * time.Minute)
		}
		return false
	})
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the attempt to stop before the upload")
	}
	c.t = c.t.Add(5 * time.Minute)
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusAbandoned)
	if n := len(blocks(t, bkt)[day7(10, 0).UnixMilli()]); n != 0 {
		t.Fatal("an overlapping block was uploaded")
	}
	if left, _ := filepath.Glob(filepath.Join(s.opts.Dir, "0*")); len(left) != 0 {
		t.Fatalf("the unused block must be removed: %v", left)
	}
}

// Compactor ignores new blocks for its consistency delay, so it can merge
// around a late block that is already in the bucket.
func TestLateWindowWaitsWhileCompactorMayBeMerging(t *testing.T) {
	_, bkt, c, s, broken := shipWithGap(t)
	c.t = day7(18, 40)
	_ = s.Sync(t.Context()) // ships 16:00, so Compactor can merge 08:00 to 16:00
	wantStatus(t, s, day7(16, 0), statusUploaded)
	broken.Store(false)
	for _, now := range []time.Time{day7(19, 30), day7(22, 30)} {
		c.t = now
		if err := s.Sync(t.Context()); err == nil || !strings.Contains(err.Error(), "may be merging") {
			t.Fatalf("expected the window to wait, got %v", err)
		}
		wantStatus(t, s, day7(10, 0), "")
	}
	c.t = day7(24+2, 40) // Compactor would have finished by now
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusUploaded)
	assertOneBlockPerWindow(t, bkt, 9)
}

func TestMayBeMerging(t *testing.T) {
	now := day7(18, 0)
	s := &Shipper{opts: Options{ScanBucket: true, Retention: 7 * 24 * time.Hour, Now: func() time.Time { return now }}}
	s.scannedAt = now.UnixMilli()
	block := func(from, to int, created time.Time) interval {
		return interval{mint: day7(from, 0).UnixMilli(), maxt: day7(to, 0).UnixMilli(), created: created.UnixMilli(), sameStreamBlock: "x"}
	}
	old, recent := day7(12, 0), day7(17, 0)
	for _, tc := range []struct {
		name   string
		blocks []interval
		want   bool
	}{
		{"nothing after the range", []interval{block(8, 10, old), block(12, 14, old), block(14, 16, recent)}, false},
		{"both ends and a newer block", []interval{block(8, 10, old), block(14, 16, old), block(16, 18, recent)}, true},
		{"since long ago", []interval{block(8, 10, old), block(14, 16, old), block(16, 18, old)}, false},
		{"an end was shipped late", []interval{block(8, 10, recent), block(14, 16, old), block(16, 18, old)}, true},
		{"without the last window, one newer block", []interval{block(8, 10, old), block(12, 14, old), block(16, 18, recent)}, false},
		{"without the last window, two newer blocks", []interval{block(8, 10, old), block(12, 14, old), block(16, 18, old), block(18, 20, recent)}, true},
		{"nothing before the window", []interval{block(12, 14, old), block(14, 16, old), block(16, 18, old), block(18, 20, recent)}, false},
	} {
		s.covered = tc.blocks
		if got := s.mayBeMerging(day7(10, 0).UnixMilli(), day7(12, 0).UnixMilli()); got != tc.want {
			t.Errorf("%s: got %v", tc.name, got)
		}
	}
	dedup := block(0, 8, old)
	dedup.sameStreamBlock = ""
	s.covered = []interval{dedup, block(8, 10, old), block(14, 16, old), block(16, 18, recent)}
	if s.mayBeMerging(day7(10, 0).UnixMilli(), day7(12, 0).UnixMilli()) {
		t.Error("no need to wait if Compactor deduplicates")
	}
	// The start of the 2-day range is older than the scanned blocks.
	s.opts.Retention = 12 * time.Hour
	s.covered = []interval{block(12, 14, old), block(46, 48, old), block(48, 50, old), block(50, 52, recent)}
	if !s.mayBeMerging(day7(10, 0).UnixMilli(), day7(12, 0).UnixMilli()) {
		t.Error("blocks from before the scan must be assumed")
	}
	s.covered = []interval{block(8, 10, recent), block(46, 48, old), block(48, 50, old), block(50, 52, old)}
	if !s.mayBeMerging(day7(10, 0).UnixMilli(), day7(12, 0).UnixMilli()) {
		t.Error("and scanned ones still count")
	}
}

func TestLateWindowShipsBeforeMergeRangeIsComplete(t *testing.T) {
	c, broken, bkt := &clock{day7(8, 5)}, new(atomic.Bool), objstore.NewInMemBucket()
	broken.Store(true)
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	s.vm = failingVM(t, day7(10, 0), broken)
	prepare(t, s)
	c.t = day7(14, 40)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the 10:00 window to fail")
	}
	broken.Store(false)
	c.t = day7(14, 50)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 3)
}

// A deduplicated block can have only the other replicas' data for a window.
// Deduplication includes vertical compaction, so shipping it late is fine.
func TestLateWindowShipsNextToDeduplicatedBlock(t *testing.T) {
	_, bkt, c, s, broken := shipWithGap(t)
	compactBucket(t, bkt, map[string]string{"prometheus_replica": "deduped"}, day7(8, 0), day7(16, 0), day7(17, 0))
	broken.Store(false)
	c.t = day7(18, 0)
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusUploaded)
}

func TestCompactedBlockCoverageAfterStateLoss(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		gap, empty bool
	}{
		{name: "complete", want: statusCovered},
		{name: "with a gap", gap: true, want: statusAbandoned}, // there is no telling which one is missing
		{name: "with an empty window", gap: true, empty: true, want: statusCovered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, bkt, c, s, broken := shipWithGap(t)
			broken.Store(tc.gap)
			c.t = day7(19, 0)
			_ = s.Sync(t.Context()) // also ships 16:00
			compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(19, 30))
			c.t = day7(20, 0)
			lost, _ := newShipper(t, t.TempDir(), bkt, c, func(o *Options) { o.InitialBackfill = 12 * time.Hour })
			lost.vm = fakeVMWith(t, new(atomic.Int64), func(_ http.ResponseWriter, r *http.Request) bool {
				return tc.empty && isWindow(r, day7(10, 0)) // 200 without data
			})
			prepare(t, lost)
			syncOK(t, lost)
			for h := 8; h < 16; h += 2 {
				wantStatus(t, lost, day7(h, 0), tc.want)
			}
			wantStatus(t, lost, day7(16, 0), statusCovered)
			if n := len(blocks(t, bkt)); n != 2 {
				t.Errorf("%d blocks in the bucket, nothing may be uploaded", n)
			}
		})
	}
}

// 10:00 is empty, and 12:00 failed but was uploaded with build-block.
func TestMergedBlockWithEmptyAndManuallyShippedWindow(t *testing.T) {
	bkt, c, broken := objstore.NewInMemBucket(), &clock{day7(8, 5)}, new(atomic.Bool)
	broken.Store(true)
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	s.vm = fakeVMWith(t, new(atomic.Int64), func(w http.ResponseWriter, r *http.Request) bool {
		if broken.Load() && isWindow(r, day7(12, 0)) {
			http.Error(w, "too many series", http.StatusUnprocessableEntity)
			return true
		}
		return broken.Load() && isWindow(r, day7(10, 0)) // late data arrives below
	})
	prepare(t, s)
	c.t = day7(16, 40)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the 12:00 window to fail")
	}
	wantStatus(t, s, day7(10, 0), statusEmpty)
	uploadMeta(t, bkt, ext.Map(), day7(12, 0).UnixMilli(), day7(14, 0).UnixMilli(), day7(16, 45), "")
	compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(17, 0))
	broken.Store(false)
	c.t = day7(18, 0)
	syncOK(t, s)
	wantStatus(t, s, day7(12, 0), statusCovered)
}

// While VictoriaMetrics can't tell which windows are empty, nothing is decided.
func TestCoverageCheckWaitsForVictoriaMetrics(t *testing.T) {
	_, bkt, c, s, _ := shipWithGap(t)
	compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(17, 0))
	c.t = day7(19, 0)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the check to fail")
	}
	wantStatus(t, s, day7(10, 0), "")
}

// A deduplicated block doesn't show whether this replica's data is in it, so
// after a corrupt state file its windows are shipped again.
func TestRecoveryDoesNotTrustDeduplicatedBlocks(t *testing.T) {
	dir, bkt, c, s, _ := shipWithGap(t)
	compactBucket(t, bkt, map[string]string{"prometheus_replica": "deduped"}, day7(8, 0), day7(16, 0), day7(17, 0))
	if err := os.WriteFile(s.statePath(), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	c.t = day7(18, 0)
	s, _ = newShipper(t, dir, bkt, c, noBackfill)
	s.vm = fakeVMWith(t, new(atomic.Int64), func(_ http.ResponseWriter, r *http.Request) bool {
		start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
		return int64(start*1000) < day7(8, 0).UnixMilli()
	})
	prepare(t, s)
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusUploaded)
}

func TestPartialUploadOfMergedWindowIsRemoved(t *testing.T) {
	_, bkt, c, s, broken := shipWithGap(t)
	partial := ulid.Make().String()
	if err := bkt.Upload(t.Context(), partial+"/chunks/000001", strings.NewReader("x")); err != nil {
		t.Fatal(err)
	}
	if err := s.update(func(st *state) { st.Inflight[key(day7(10, 0).UnixMilli())] = partial }); err != nil {
		t.Fatal(err)
	}
	s.getAttempt(day7(10, 0).UnixMilli()).block = &blockbuilder.Stats{ULID: ulid.MustParse(partial), Dir: filepath.Join(s.opts.Dir, partial)}
	compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(17, 0))
	broken.Store(false)
	c.t = day7(18, 0)
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusAbandoned)
	if n := objects(t, bkt, partial); n != 0 {
		t.Fatalf("%d objects of the partial upload left", n)
	}
}

// An outage must not leave a built block behind for every window.
func TestLongBucketOutageKeepsOneBlock(t *testing.T) {
	bkt := &outageBucket{Bucket: objstore.NewInMemBucket()}
	c := &clock{day7(8, 5)}
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	prepare(t, s)
	bkt.down.Store(true)
	for range 24 * 6 {
		c.t = c.t.Add(10 * time.Minute)
		_ = s.Sync(t.Context())
	}
	if kept, _ := filepath.Glob(filepath.Join(s.opts.Dir, "0*")); len(kept) > 1 {
		t.Fatalf("%d built blocks on disk after a day, want at most one", len(kept))
	}
	bkt.down.Store(false)
	c.t = c.t.Add(time.Hour)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt.Bucket, 12)
}

type outageBucket struct {
	objstore.Bucket
	down atomic.Bool
}

var errDown = errors.New("bucket is down")

func (b *outageBucket) Iter(ctx context.Context, dir string, f func(string) error, o ...objstore.IterOption) error {
	if b.down.Load() {
		return errDown
	}
	return b.Bucket.Iter(ctx, dir, f, o...)
}

func (b *outageBucket) Exists(ctx context.Context, name string) (bool, error) {
	if b.down.Load() {
		return false, errDown
	}
	return b.Bucket.Exists(ctx, name)
}

func (b *outageBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if b.down.Load() {
		return objstore.ObjectAttributes{}, errDown
	}
	return b.Bucket.Attributes(ctx, name)
}

func (b *outageBucket) Upload(ctx context.Context, name string, r io.Reader, o ...objstore.ObjectUploadOption) error {
	if b.down.Load() {
		return errDown
	}
	return b.Bucket.Upload(ctx, name, r, o...)
}

// Unreadable metadata of one block stops late windows, not new ones.
func TestUnreadableMetadataOnlyStopsLateWindows(t *testing.T) {
	_, bkt, c, s, broken := shipWithGap(t)
	broken.Store(false)
	uploadMeta(t, bkt, nil, 0, 0, day7(17, 0), "{not json")
	c.t = day7(19, 0)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the late window to fail")
	}
	wantStatus(t, s, day7(10, 0), "")
	wantStatus(t, s, day7(16, 0), statusUploaded)
}

func TestLongerUnmergedBlockCoversItsWindows(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	uploadMeta(t, bkt, ext.Map(), w06, w06+6*hour, t0.Add(-10*time.Minute), "") // from a longer block duration
	s, exports := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
	syncOK(t, s)
	if windowCount(s, "covered") != 3 || exports.Load() != 0 {
		t.Fatalf("covered=%d exports=%d, want all three windows covered", windowCount(s, "covered"), exports.Load())
	}
}

func TestWindowsClosingWhileStartUpFailsAreShipped(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run("restart="+strconv.FormatBool(restart), func(t *testing.T) {
			dir, bkt, c := t.TempDir(), objstore.NewInMemBucket(), &clock{day7(8, 5)}
			bad := uploadMeta(t, bkt, nil, 0, 0, day7(7, 0), "{not json")
			s, _ := newShipper(t, dir, bkt, c, noBackfill)
			run := func() {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				if err := s.Run(ctx); err != nil {
					t.Fatal(err)
				}
			}
			run()
			if testutil.ToFloat64(s.ready) != 0 {
				t.Error("not ready while the scan fails")
			}
			c.t = day7(20, 40) // six windows closed since the start
			if restart {
				s, _ = newShipper(t, dir, bkt, c, noBackfill)
			}
			run()
			if age, pending := testutil.ToFloat64(s.oldestAge), testutil.ToFloat64(s.pending); age != day7(20, 40).Sub(day7(10, 0)).Seconds() || pending != 6 {
				t.Errorf("a failing start-up must show in the metrics: age=%v pending=%v", age, pending)
			}
			if got := s.OldestUnshipped(); got > day7(8, 0).UnixMilli() {
				t.Errorf("unshipped windows must stay queryable, StoreAPI starts at %s", time.UnixMilli(got).UTC())
			}
			if err := bkt.Delete(t.Context(), bad+"/meta.json"); err != nil {
				t.Fatal(err)
			}
			prepare(t, s)
			syncOK(t, s)
			assertOneBlockPerWindow(t, bkt, 6)
			if testutil.ToFloat64(s.ready) != 1 {
				t.Error("ready after the scan succeeded")
			}
		})
	}
}

func TestSettingsCanBeCorrectedBeforeFirstUse(t *testing.T) {
	dir, c := t.TempDir(), &clock{day7(8, 5)}
	first, _ := newShipper(t, dir, objstore.NewInMemBucket(), c, noBackfill) // never gets to the bucket
	c.t = day7(12, 40)
	bkt := objstore.NewInMemBucket()
	relabel := func(o *Options) { o.ExternalLabels = labels.FromStrings("prometheus_replica", "vm-1") }
	s, _ := newShipper(t, dir, bkt, c, noBackfill, relabel)
	if s.st.Since != first.st.Since {
		t.Error("the first start is still when this shipper became responsible")
	}
	prepare(t, s)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 2) // 08:00 and 10:00
}

func TestBackfillCanBeAddedBeforeFirstUse(t *testing.T) {
	dir, c, bkt := t.TempDir(), &clock{day7(8, 5)}, objstore.NewInMemBucket()
	newShipper(t, dir, bkt, c, noBackfill)
	c.t = day7(8, 40)
	s, _ := newShipper(t, dir, bkt, c, func(o *Options) { o.InitialBackfill = 4 * time.Hour })
	prepare(t, s)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 2) // 04:00 and 06:00
}

func TestRecoverySurvivesRestartBeforeFirstSync(t *testing.T) {
	dir, bkt, c := t.TempDir(), objstore.NewInMemBucket(), &clock{day7(0, 5)}
	s, _ := newShipper(t, dir, bkt, c, noBackfill)
	prepare(t, s)
	if err := os.WriteFile(s.statePath(), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	c.t = day7(10, 40)
	for range 2 { // the first one stops before its first sync
		s, _ = newShipper(t, dir, bkt, c, noBackfill)
		prepare(t, s)
	}
	syncOK(t, s)
	got := blocks(t, bkt)
	for h := 0; h < 10; h += 2 {
		if len(got[day7(h, 0).UnixMilli()]) != 1 {
			t.Errorf("window %02d:00 was not recovered", h)
		}
	}
}

func TestLongDowntimeIsCounted(t *testing.T) {
	for _, catchUp := range []time.Duration{44 * time.Hour, 0} {
		t.Run(catchUp.String(), func(t *testing.T) {
			dir, bkt, c := t.TempDir(), objstore.NewInMemBucket(), &clock{day7(0, 5)}
			mods := []func(*Options){noBackfill, func(o *Options) { o.MaxCatchUp = catchUp }}
			s, _ := newShipper(t, dir, bkt, c, mods...)
			prepare(t, s)
			c.t = day7(2, 40)
			syncOK(t, s)
			c.t = c.t.Add(120 * time.Hour) // 60 more windows
			s, _ = newShipper(t, dir, bkt, c, mods...)
			s.vm = emptyVM(t)
			prepare(t, s)
			syncOK(t, s)
			built, lost := windowCount(s, "empty"), windowCount(s, "abandoned")
			if built == 0 || lost == 0 || built+lost != 60 {
				t.Fatalf("every window must be accounted for: built=%d abandoned=%d, want 60 in total", built, lost)
			}
			// Pruned outcomes must not be counted again.
			for range 3 {
				c.t = c.t.Add(2 * time.Hour)
				syncOK(t, s)
			}
			if got := windowCount(s, "abandoned"); got != lost {
				t.Fatalf("abandoned windows counted again: %d, want %d", got, lost)
			}
		})
	}
}

// State of 0.1.1 that has been running for days: outcomes older than the
// retention are pruned, but its floor is still the very first window.
func TestStateFrom011KeepsWorking(t *testing.T) {
	dir, bkt, c := t.TempDir(), objstore.NewInMemBucket(), &clock{day7(0, 5)}
	s, _ := newShipper(t, dir, bkt, c, noBackfill)
	s.vm = emptyVM(t)
	prepare(t, s)
	for range 60 {
		c.t = c.t.Add(2 * time.Hour)
		syncOK(t, s)
	}
	if err := s.update(func(st *state) { st.Since, st.Floor = 0, day7(0, 0).UnixMilli() }); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(s.statePath()); err != nil || strings.Contains(string(b), "since") {
		t.Fatalf("not a 0.1.1 state: %v", err)
	}
	c.t = c.t.Add(2 * time.Hour)
	s, _ = newShipper(t, dir, bkt, c, noBackfill)
	prepare(t, s)
	syncOK(t, s)
	if windowCount(s, "abandoned") != 0 || windowCount(s, "uploaded") != 1 {
		t.Fatalf("abandoned=%d uploaded=%d, want only the new window", windowCount(s, "abandoned"), windowCount(s, "uploaded"))
	}
}

// 0.1.1 stopped between writing the bucket marker and its first sync.
func TestStateFrom011BeforeFirstSync(t *testing.T) {
	dir, bkt, c := t.TempDir(), objstore.NewInMemBucket(), &clock{day7(8, 5)}
	s, _ := newShipper(t, dir, bkt, c, noBackfill)
	prepare(t, s)
	if err := s.update(func(st *state) { st.Since, st.Floor = 0, 0 }); err != nil {
		t.Fatal(err)
	}
	s, _ = newShipper(t, dir, bkt, c, noBackfill)
	prepare(t, s)
	c.t = day7(10, 40)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 1)
	if windowCount(s, "abandoned") != 0 {
		t.Fatal("windows from before the first start were counted")
	}
}

func TestLongClockJumpDoesNotDuplicateBlocks(t *testing.T) {
	bkt, c := objstore.NewInMemBucket(), &clock{day7(0, 5)}
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	prepare(t, s)
	c.t = day7(10, 40)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 5)
	shipped := s.vm
	s.vm = emptyVM(t) // no data in the future
	for range 3 {
		c.t = c.t.Add(40 * time.Hour)
		syncOK(t, s)
	}
	abandoned := windowCount(s, "abandoned")
	c.t, s.vm = day7(12, 40), shipped
	syncOK(t, s)
	got := blocks(t, bkt)
	for h := 0; h < 12; h += 2 {
		if n := len(got[day7(h, 0).UnixMilli()]); n != 1 {
			t.Errorf("window %02d:00 has %d blocks", h, n)
		}
	}
	if n := windowCount(s, "abandoned"); n != abandoned {
		t.Errorf("%d windows counted as abandoned after the correction", n-abandoned)
	}
}

func TestFirstStartWithClockAhead(t *testing.T) {
	bkt, c := objstore.NewInMemBucket(), &clock{day7(8, 5).Add(48 * time.Hour)}
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	prepare(t, s)
	c.t = day7(8, 6)
	syncOK(t, s)
	c.t = day7(12, 40)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 2) // 08:00 and 10:00
}

func TestWindowsEmptyBecauseClockWasAheadAreBuilt(t *testing.T) {
	c := &clock{day7(8, 5)}
	now := c.t // VictoriaMetrics has no data after this
	bkt := objstore.NewInMemBucket()
	s, _ := newShipper(t, t.TempDir(), bkt, c, noBackfill)
	s.vm = fakeVMWith(t, new(atomic.Int64), func(_ http.ResponseWriter, r *http.Request) bool {
		start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
		return int64(start*1000) > now.UnixMilli()
	})
	prepare(t, s)
	c.t = now.Add(24 * time.Hour)
	syncOK(t, s)
	wantStatus(t, s, day7(12, 0), statusEmpty)
	c.t = now.Add(time.Minute)
	syncOK(t, s)
	c.t = day7(14, 40)
	now = c.t
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusUploaded)
	wantStatus(t, s, day7(12, 0), statusUploaded)
}

func TestDamagedLocalBlockIsRebuilt(t *testing.T) {
	bkt := &faultyBucket{Bucket: objstore.NewInMemBucket(), failIndexUploads: 1}
	c := &clock{t0}
	s, exports := newShipper(t, t.TempDir(), bkt, c)
	prepare(t, s)
	if err := s.Sync(t.Context()); err == nil {
		t.Fatal("expected the injected upload failure")
	}
	kept, _ := filepath.Glob(filepath.Join(s.opts.Dir, "*", blockbuilder.IndexFilename))
	if len(kept) != 1 {
		t.Fatalf("expected one kept block, got %v", kept)
	}
	if err := os.Remove(kept[0]); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		c.t = c.t.Add(5 * time.Minute)
		_ = s.Sync(t.Context())
	}
	assertOneBlockPerWindow(t, bkt.Bucket, 3)
	if exports.Load() != 4 {
		t.Errorf("%d exports, want one rebuild", exports.Load())
	}
	partial := filepath.Base(filepath.Dir(kept[0]))
	if n := objects(t, bkt.Bucket, partial); n != 0 {
		t.Errorf("%d objects of the damaged block left in the bucket", n)
	}
}

func TestScanSkipsBlocksOlderThanRetention(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	uploadMeta(t, bkt, nil, 0, 0, t0.Add(-30*24*time.Hour), "{not json")
	s, _ := newShipper(t, t.TempDir(), bkt, &clock{t0})
	prepare(t, s)
}

func TestWindowResultsAreExportedFromTheStart(t *testing.T) {
	s, _ := newShipper(t, t.TempDir(), objstore.NewInMemBucket(), &clock{t0})
	if n := testutil.CollectAndCount(s.windows); n != 6 {
		t.Fatalf("%d series, want one per result: increase() misses the first event of a new series", n)
	}
}
