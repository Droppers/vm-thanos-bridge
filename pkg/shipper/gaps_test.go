package shipper

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		start, _ := strconv.ParseFloat(r.Form.Get("start"), 64)
		if !broken.Load() || int64(start*1000) != w.UnixMilli() {
			return false
		}
		http.Error(rw, "too many series", http.StatusUnprocessableEntity)
		return true
	})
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
	c.t = day7(18, 0)
	var once atomic.Bool
	s.vm = fakeVMWith(t, new(atomic.Int64), func(http.ResponseWriter, *http.Request) bool {
		if once.CompareAndSwap(false, true) {
			compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(18, 0))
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
	if n := len(blocks(t, bkt)); n != 1 {
		t.Fatalf("%d blocks in the bucket, want only the compacted one", n)
	}
	if left, _ := filepath.Glob(filepath.Join(s.opts.Dir, "0*")); len(left) != 0 {
		t.Fatalf("the unused block must be removed: %v", left)
	}
}

func TestLateWindowShipsWhenNothingWasCompacted(t *testing.T) {
	_, bkt, c, s, broken := shipWithGap(t)
	broken.Store(false)
	c.t = day7(18, 0)
	syncOK(t, s)
	wantStatus(t, s, day7(10, 0), statusUploaded)
	assertOneBlockPerWindow(t, bkt, 4)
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
		gap        bool
	}{{"complete", statusCovered, false}, {"with a gap", statusAbandoned, true}} {
		t.Run(tc.name, func(t *testing.T) {
			_, bkt, c, s, broken := shipWithGap(t)
			if !tc.gap {
				broken.Store(false)
				c.t = day7(16, 45)
				syncOK(t, s)
			}
			compactBucket(t, bkt, ext.Map(), day7(8, 0), day7(16, 0), day7(17, 0))
			c.t = day7(18, 0)
			lost, exports := newShipper(t, t.TempDir(), bkt, c, func(o *Options) { o.InitialBackfill = 10 * time.Hour })
			prepare(t, lost)
			syncOK(t, lost)
			for h := 8; h < 16; h += 2 {
				wantStatus(t, lost, day7(h, 0), tc.want) // with a gap, there is no telling which one is missing
			}
			if exports.Load() != 0 || len(blocks(t, bkt)) != 1 {
				t.Errorf("nothing may be built or uploaded: exports=%d blocks=%d", exports.Load(), len(blocks(t, bkt)))
			}
		})
	}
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
	newShipper(t, dir, objstore.NewInMemBucket(), c, noBackfill) // never gets to the bucket
	c.t = day7(12, 40)
	bkt := objstore.NewInMemBucket()
	s, _ := newShipper(t, dir, bkt, c, noBackfill, func(o *Options) { o.ExternalLabels = labels.FromStrings("prometheus_replica", "vm-1") })
	prepare(t, s)
	syncOK(t, s)
	assertOneBlockPerWindow(t, bkt, 2) // 08:00 and 10:00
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
	if err := s.update(func(st *state) { st.Since = 0 }); err != nil {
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
