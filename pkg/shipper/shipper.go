// Package shipper periodically turns closed time windows from VictoriaMetrics
// into TSDB blocks and uploads them to object storage, like the Thanos sidecar
// shipper does for Prometheus blocks.
//
// Guarantees it aims for (see shipper_test.go):
//   - at most one block per window and replica: the block ULID is persisted
//     before the upload, failed uploads are retried with the same block (same
//     ULID, also after a restart, resuming with the files not yet stored), and
//     an in-flight block is always resolved against the bucket before a window
//     is built again;
//   - never skip a window silently (windows that can no longer be shipped are
//     recorded as abandoned and counted);
//   - the StoreAPI keeps serving a window until it has been in the bucket for a
//     grace period (Store Gateway sync + Query endpoint refresh);
//   - failures back off per window, and a bucket outage does not make every
//     pending window rebuild from VictoriaMetrics every interval.
package shipper

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"

	"github.com/Droppers/vm-thanos-bridge/pkg/blockbuilder"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

// Options configures the shipper.
type Options struct {
	BlockDuration    time.Duration // window size, 2h like Prometheus
	UploadDelay      time.Duration // wait after window end before building (late samples)
	ExtraUploadDelay time.Duration // added to UploadDelay, e.g. to stagger replicas
	InitialBackfill  time.Duration // on first start, also ship windows this far back
	MaxCatchUp       time.Duration // never build windows older than this (must be < Retention)
	Retention        time.Duration // VictoriaMetrics retention
	HandoffGrace     time.Duration // keep serving a window via StoreAPI this long after upload
	Interval         time.Duration // how often to check for closed windows
	MaxBackoff       time.Duration // cap of the per-window retry backoff (default 30m)
	Dir              string        // working dir (builds + state file); should be on a PVC
	RunBufferBytes   int
	ExternalLabels   labels.Labels
	ReplicaLabels    []string // external label names Thanos deduplicates on (e.g. prometheus_replica)
	ScanBucket       bool     // scan bucket metas on start to avoid overlapping uploads
	// CoalesceSamples: see blockbuilder.Options.
	CoalesceSamples int
	// ExportFormat for window exports (default native). If a native export
	// can't be decoded, the window is built again with JSON, and JSON is used
	// from then on.
	ExportFormat vm.ExportFormat
	// ShutdownUploadTimeout lets an upload that is in progress when Run's
	// context is cancelled continue for up to this long, so a shutdown doesn't
	// throw away a nearly uploaded block (0 = abort it right away). Builds in
	// progress are always aborted.
	ShutdownUploadTimeout time.Duration
	Now                   func() time.Time // for tests
}

const (
	statusUploaded  = "uploaded"
	statusEmpty     = "empty"
	statusCovered   = "covered-in-bucket"
	statusAbandoned = "abandoned"

	stateVersion = 3

	// rescanAfter is the age from which the bucket scan is repeated before a
	// late window is shipped.
	rescanAfter = time.Minute
	// mergeWait is how long Compactor gets to merge a range once it can: its
	// --consistency-delay (30m), and the time until it's done with that range.
	mergeWait = 4 * time.Hour
)

// mergeRanges are the ranges Compactor merges blocks into.
var mergeRanges = []time.Duration{2 * time.Hour, 8 * time.Hour, 2 * 24 * time.Hour, 14 * 24 * time.Hour}

// sinceAlways: see state.Since.
const sinceAlways = 1

type windowState struct {
	Status string `json:"status"`
	ULID   string `json:"ulid,omitempty"`
	// UploadedAt is when the data became available in the bucket (ms): our
	// upload, or the creation time of the newest covering block.
	UploadedAt int64 `json:"uploaded_at,omitempty"`
}

type stateIdentity struct {
	ExternalLabels  string `json:"external_labels"`
	BlockDurationMS int64  `json:"block_duration_ms"`
}

type state struct {
	Version      int           `json:"version"`
	Identity     stateIdentity `json:"identity"`
	BucketMarker string        `json:"bucket_marker"`
	// Floor is the first window start (ms) that isn't settled yet: the first one
	// this shipper is responsible for, later the oldest one kept in Windows.
	Floor int64 `json:"floor"`
	// Since is when this state was created (ms). Windows that became due later
	// were only ever shipped by this shipper if Windows says so. sinceAlways
	// treats all windows that way; 0 means written by 0.1.1.
	Since   int64                  `json:"since,omitempty"`
	Windows map[string]windowState `json:"windows"`
	// Inflight maps window start to the ULID being uploaded (crash/lost-response recovery).
	Inflight map[string]string `json:"inflight,omitempty"`
}

func (st state) clone() state {
	c := st
	c.Windows = maps.Clone(st.Windows)
	if c.Windows == nil {
		c.Windows = map[string]windowState{}
	}
	c.Inflight = maps.Clone(st.Inflight)
	if c.Inflight == nil {
		c.Inflight = map[string]string{}
	}
	return c
}

// interval is a time range covered by a block in the bucket. created is when
// it became available there (ms).
type interval struct {
	mint, maxt, created int64
	sameStreamBlock     string      // ULID if the block has exactly our external labels
	sources             []ulid.ULID // the uploaded blocks it was compacted from (itself if it wasn't)
}

// attempt is the in-memory retry state of a window.
type attempt struct {
	failures int
	next     int64               // earliest next try (ms)
	block    *blockbuilder.Stats // built block kept for upload retries
}

// bucketError marks failures of the object storage itself: later windows
// would fail the same way, so a sync round stops at the first one.
type bucketError struct{ err error }

func (e *bucketError) Error() string { return e.err.Error() }
func (e *bucketError) Unwrap() error { return e.err }

// Shipper uploads blocks built from VictoriaMetrics.
type Shipper struct {
	logger *slog.Logger
	vm     *vm.Client
	bkt    objstore.Bucket
	opts   Options

	mu             sync.Mutex
	st             state
	bucketVerified bool           // state cannot authorize a query handoff until the destination is checked
	covered        []interval     // sorted result of the last bucket scan, only used by the shipping loop
	scannedAt      int64          // when that scan ran (ms)
	scanErr        error          // and how it failed
	hasData        map[int64]bool // whether VictoriaMetrics has data for a window, for those checked by checkForData
	attempts       map[int64]*attempt
	// Object storage backoff: after a bucket error nothing is built or uploaded
	// until bucketRetryAt (a storage outage must not make the shipper build
	// every pending window and keep all those blocks on disk).
	bucketFailures int
	bucketRetryAt  int64

	windows *prometheus.CounterVec
	ready   prometheus.Gauge
	// nativeFailed: a native export could not be decoded; JSON is used since.
	nativeFailed    atomic.Bool
	nativeFallbacks prometheus.Counter
	lastWindow      prometheus.Gauge
	lastSuccess     prometheus.Gauge
	pending         prometheus.Gauge
	oldestAge       prometheus.Gauge
	storeStart      prometheus.Gauge
	phase           *prometheus.HistogramVec
	blockSeries     prometheus.Gauge
	blockSamples    prometheus.Gauge
	resumedBytes    prometheus.Counter
}

// New creates a shipper and loads its state file.
func New(logger *slog.Logger, c *vm.Client, bkt objstore.Bucket, opts Options, reg prometheus.Registerer) (*Shipper, error) {
	if opts.BlockDuration <= 0 || opts.BlockDuration%time.Minute != 0 {
		return nil, fmt.Errorf("invalid block duration %s", opts.BlockDuration)
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Minute
	}
	if opts.MaxBackoff <= 0 {
		opts.MaxBackoff = 30 * time.Minute
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Retention <= 0 {
		opts.Retention = 48 * time.Hour
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	f := promauto.With(reg)
	s := &Shipper{
		logger: logger, vm: c, bkt: bkt, opts: opts, attempts: map[int64]*attempt{}, hasData: map[int64]bool{},
		nativeFallbacks: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_shipper_native_export_fallbacks_total",
			Help: "Windows built again with the JSON export because the native export could not be decoded (JSON is used from then on).",
		}),
		windows: f.NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_shipper_windows_total",
			Help: "Processed windows by result (uploaded, empty, covered, failed, abandoned, recovered).",
		}, []string{"result"}),
		ready: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_ready",
			Help: "1 once the start-up checks (bucket access, interrupted uploads, bucket scan) succeeded. Nothing is shipped before that.",
		}),
		lastWindow: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_uploaded_window_end_timestamp_seconds", Help: "End of the most recent uploaded window.",
		}),
		lastSuccess: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_success_timestamp_seconds", Help: "Time of the last successful upload.",
		}),
		pending: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_pending_windows", Help: "Closed windows past the upload delay that are not shipped yet.",
		}),
		oldestAge: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_oldest_unshipped_window_age_seconds",
			Help: "Time since the end of the oldest closed window whose data is not in the bucket (0 = none). " +
				"Normally stays below upload delay + build time; alert well before max-catch-up.",
		}),
		storeStart: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_storeapi_window_start_timestamp_seconds",
			Help: "Start of the oldest window the StoreAPI keeps serving because it is not yet reliably queryable from the bucket.",
		}),
		phase: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "vmbridge_shipper_phase_duration_seconds", Help: "Duration of block build/upload phases.",
			Buckets: prometheus.ExponentialBuckets(0.5, 2, 14),
		}, []string{"phase"}),
		blockSeries: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_block_series", Help: "Series in the last uploaded block.",
		}),
		blockSamples: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_block_samples", Help: "Samples in the last uploaded block.",
		}),
		resumedBytes: f.NewCounter(prometheus.CounterOpts{
			Name: "vmbridge_shipper_upload_resumed_bytes_total",
			Help: "Bytes of block files not uploaded again because an interrupted earlier attempt of the same block had stored them.",
		}),
	}
	// Export every result from the start: increase() misses the first event of
	// a counter that appears together with it.
	for _, r := range []string{"uploaded", "empty", "covered", "failed", "abandoned", "recovered"} {
		s.windows.WithLabelValues(r)
	}
	if err := s.loadState(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Shipper) now() int64 { return s.opts.Now().UnixMilli() }

func (s *Shipper) dur() int64 { return s.opts.BlockDuration.Milliseconds() }

func (s *Shipper) statePath() string { return filepath.Join(s.opts.Dir, "vmbridge-shipper.json") }

// loadState reads the state file. A file that cannot be used (corrupt, or
// written by a newer version) is moved aside: the shipper then starts over from
// the catch-up cutoff and relies on the bucket scan, which is replica-aware and
// fails closed, to skip what is already uploaded. Older state and state with
// windows but without a bucket binding are rejected without changing the file.
//
// The first window is persisted right away: windows that close while the
// bucket can't be used yet, or before a restart, must not be forgotten.
func (s *Shipper) loadState() error {
	identity := stateIdentity{
		ExternalLabels:  s.opts.ExternalLabels.String(),
		BlockDurationMS: s.dur(),
	}
	now := s.now()
	s.st = state{Version: stateVersion, Identity: identity, Since: now}.clone()
	startAt := func(floor int64) error { return s.update(func(st *state) { st.Floor = floor }) }
	firstStart := floorTo(now-s.opts.InitialBackfill.Milliseconds(), s.dur())
	b, err := os.ReadFile(s.statePath())
	if errors.Is(err, os.ErrNotExist) {
		return startAt(firstStart)
	}
	if err != nil {
		return err
	}
	var st state
	reason := ""
	if err := json.Unmarshal(b, &st); err != nil {
		reason = "unparsable: " + err.Error()
	} else if st.Version > stateVersion {
		reason = fmt.Sprintf("written by a newer version (%d)", st.Version)
	}
	if reason != "" {
		aside := fmt.Sprintf("%s.unusable-%d", s.statePath(), s.now())
		if err := os.Rename(s.statePath(), aside); err != nil {
			return fmt.Errorf("shipper state %s and moving it aside failed: %w", reason, err)
		}
		s.logger.Error("shipper state unusable, moved aside; recovering from the bucket scan", "reason", reason, "moved_to", aside)
		if s.opts.ScanBucket {
			// A deduplicated block doesn't tell whether this replica's data is in it.
			s.st.Since = sinceAlways
			return startAt(s.catchUpCutoff(now))
		}
		return startAt(firstStart)
	}
	unused := st.BucketMarker == "" && len(st.Windows)+len(st.Inflight) == 0 // never got to the bucket
	if st.Version < stateVersion || (st.BucketMarker == "" && !unused) {
		return fmt.Errorf("%s has no supported bucket binding (state version %d); keep the old directory and use a new --shipper.dir with --shipper.scan-bucket enabled", s.statePath(), st.Version)
	}
	if unused { // the settings can still change, but don't forget windows since the first start
		s.st.Since = st.Since
		return startAt(min(firstStart, floorTo(st.Floor, s.dur())))
	}
	if st.Identity != identity {
		return fmt.Errorf("%s belongs to a different external label set or block duration; use a different --shipper.dir for a new stream", s.statePath())
	}
	s.st = st.clone()
	switch {
	case st.Floor == 0: // written by 0.1.1 before its first sync
		s.st.Since = now
		return startAt(firstStart)
	case st.Since == 0: // written by 0.1.1, which removed old windows without moving Floor
		oldest := floorTo(now-s.opts.Retention.Milliseconds(), s.dur())
		for k := range st.Windows {
			if w, err := strconv.ParseInt(k, 10, 64); err == nil {
				oldest = min(oldest, w)
			}
		}
		s.st.Since = sinceAlways
		return startAt(max(st.Floor, oldest))
	}
	return nil
}

// catchUpCutoff is the oldest window that may still be built.
func (s *Shipper) catchUpCutoff(now int64) int64 {
	cutoff := floorTo(now-s.opts.Retention.Milliseconds(), s.dur())
	if s.opts.MaxCatchUp > 0 {
		cutoff = max(cutoff, floorTo(now-s.opts.MaxCatchUp.Milliseconds(), s.dur())+s.dur())
	}
	return cutoff
}

// dueAt is when the window starting at w is shipped, if all goes well (ms).
func (s *Shipper) dueAt(w int64) int64 {
	return w + s.dur() + (s.opts.UploadDelay + s.opts.ExtraUploadDelay).Milliseconds()
}

const bucketMarkerPrefix = "vmbridge-state/"

// ensureBucket verifies the actual bucket and prefix, independently of how
// the credentials or client config were supplied. Prepare and Sync run serially.
func (s *Shipper) ensureBucket(ctx context.Context) error {
	s.mu.Lock()
	verified, marker := s.bucketVerified, s.st.BucketMarker
	s.mu.Unlock()
	if verified {
		return nil
	}
	if marker == "" {
		marker = ulid.Make().String()
		// Publish the marker first. A crash before the local write can leave
		// an unused marker, but never a state file pointing to a missing one.
		if err := s.bkt.Upload(ctx, bucketMarkerPrefix+marker, strings.NewReader("vm-thanos-bridge\n")); err != nil {
			return fmt.Errorf("write shipper state marker: %w", err)
		}
		if err := s.update(func(st *state) { st.BucketMarker = marker }); err != nil {
			return err
		}
	} else {
		if _, err := ulid.ParseStrict(marker); err != nil {
			return fmt.Errorf("invalid bucket marker in %s: %w", s.statePath(), err)
		}
		name := bucketMarkerPrefix + marker
		found, err := s.bkt.Exists(ctx, name)
		if err != nil {
			return fmt.Errorf("check shipper state marker %s: %w", name, err)
		}
		if !found {
			return fmt.Errorf("shipper state marker %s is missing from the configured bucket/prefix; check the destination, or use a different --shipper.dir for a new stream", name)
		}
	}
	s.mu.Lock()
	s.bucketVerified = true
	s.mu.Unlock()
	return nil
}

// writeState persists st durably (write, fsync, rename, fsync dir).
func (s *Shipper) writeState(st state) error {
	b, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.statePath() + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.statePath()); err != nil {
		return err
	}
	if d, err := os.Open(s.opts.Dir); err == nil {
		_ = d.Sync() // best effort: not every platform supports fsync on directories
		d.Close()
	}
	return nil
}

// update applies fn to a copy of the state and persists it; the in-memory
// state only advances when the write succeeded.
func (s *Shipper) update(fn func(*state)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := s.st.clone()
	fn(&next)
	if err := s.writeState(next); err != nil {
		return fmt.Errorf("persist shipper state: %w", err)
	}
	s.st = next
	return nil
}

func key(ms int64) string { return strconv.FormatInt(ms, 10) }

func floorTo(ms, step int64) int64 {
	q := ms / step
	if ms%step != 0 && ms < 0 {
		q--
	}
	return q * step
}

// Prepare runs the start-up steps: adopting blocks whose upload was
// interrupted, local cleanup, in-flight reconciliation and the bucket scan. Run
// calls it; it is exported for tests.
func (s *Shipper) Prepare(ctx context.Context) error {
	if err := s.ensureBucket(ctx); err != nil {
		return err
	}
	keep := s.adoptKeptBlocks()
	if err := blockbuilder.CleanupWorkDirs(s.opts.Dir, func(name string) bool { return keep[name] }); err != nil {
		s.logger.Warn("cleanup of old build dirs failed", "err", err)
	}
	if err := s.reconcileInflight(ctx); err != nil {
		return fmt.Errorf("reconcile in-flight uploads: %w", err)
	}
	if s.opts.ScanBucket {
		if err := s.scanBucket(ctx); err != nil {
			return fmt.Errorf("scan bucket: %w", err)
		}
	}
	s.ready.Set(1)
	return nil
}

// Run blocks until ctx is cancelled.
func (s *Shipper) Run(ctx context.Context) error {
	for {
		err := s.Prepare(ctx)
		if err == nil {
			break
		}
		s.logger.Error("shipper start-up failed, retrying (nothing is shipped until it succeeds)", "err", err)
		_, todo := s.unshipped(s.now())
		s.pending.Set(float64(len(todo)))
		s.updateGauges()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(30 * time.Second):
		}
	}
	t := time.NewTicker(s.opts.Interval)
	defer t.Stop()
	for {
		if err := s.Sync(ctx); err != nil && ctx.Err() == nil {
			s.logger.Warn("shipper sync failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// adoptKeptBlocks finds the local blocks of in-flight uploads that survived a
// restart, so that their upload resumes (same ULID) instead of the window
// being rebuilt from VictoriaMetrics. A block is only adopted if it is
// complete and matches the current window and external labels; otherwise the
// window is rebuilt as before. It returns the block dir names to keep.
func (s *Shipper) adoptKeptBlocks() map[string]bool {
	type candidate struct {
		mint int64
		id   string
	}
	keep := map[string]bool{}
	var cands []candidate
	s.mu.Lock()
	for k, id := range s.st.Inflight {
		mint, err := strconv.ParseInt(k, 10, 64)
		if err != nil {
			continue
		}
		if _, done := s.st.Windows[k]; done {
			continue
		}
		if a := s.attempts[mint]; a != nil && a.block != nil && a.block.ULID.String() == id {
			keep[id] = true // adopted by an earlier Prepare call
			continue
		}
		cands = append(cands, candidate{mint, id})
	}
	s.mu.Unlock()

	for _, c := range cands {
		logger := s.logger.With("window", time.UnixMilli(c.mint).UTC().Format(time.RFC3339), "ulid", c.id)
		st, m, err := blockbuilder.LoadBlock(filepath.Join(s.opts.Dir, c.id))
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				logger.Warn("local block of an interrupted upload is unusable; the window is built again", "err", err)
			}
			continue
		}
		if m.MinTime != c.mint || m.MaxTime != c.mint+s.dur() || !labels.Equal(labels.FromMap(m.Thanos.Labels), s.opts.ExternalLabels) {
			logger.Info("local block of an interrupted upload doesn't match the current window or external labels; the window is built again")
			continue
		}
		s.mu.Lock()
		a := s.attempts[c.mint]
		if a == nil {
			a = &attempt{}
			s.attempts[c.mint] = a
		}
		a.block = st
		s.mu.Unlock()
		keep[c.id] = true
		logger.Info("resuming the upload of a block kept across a restart", "series", st.Series, "samples", st.Samples)
	}
	return keep
}

// hasKeptBlock reports whether the block with this ULID is kept locally for
// the window, so its upload can resume.
func (s *Shipper) hasKeptBlock(mint int64, id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.attempts[mint]
	return a != nil && a.block != nil && a.block.ULID.String() == id
}

// reconcileInflight resolves all persisted in-flight uploads (start-up).
func (s *Shipper) reconcileInflight(ctx context.Context) error {
	s.mu.Lock()
	inflight := maps.Clone(s.st.Inflight)
	s.mu.Unlock()
	for w, id := range inflight {
		ms, err := strconv.ParseInt(w, 10, 64)
		if err != nil {
			continue
		}
		if _, err := s.reconcileOne(ctx, ms, id, true); err != nil {
			return err
		}
	}
	return nil
}

// reconcileOne resolves an in-flight upload: a block whose meta.json exists is
// complete (the window is marked uploaded). Otherwise, a kept block can resume
// if resumeKept is true; a superseded or unresumable partial is deleted. An
// error means the entry is kept for another attempt.
func (s *Shipper) reconcileOne(ctx context.Context, mint int64, idStr string, resumeKept bool) (complete bool, err error) {
	k := key(mint)
	id, perr := ulid.Parse(idStr)
	if perr != nil {
		return false, s.update(func(st *state) { delete(st.Inflight, k) })
	}
	complete, err = s.bkt.Exists(ctx, path.Join(idStr, blockbuilder.MetaFilename))
	if err != nil {
		return false, err
	}
	if !complete {
		if resumeKept && s.hasKeptBlock(mint, idStr) {
			return false, nil // the next sync resumes its upload
		}
		if err := blockbuilder.DeletePartial(ctx, s.bkt, id); err != nil {
			return false, fmt.Errorf("delete partial upload %s: %w", idStr, err)
		}
		return false, s.update(func(st *state) { delete(st.Inflight, k) })
	}
	now := s.now()
	if err := s.update(func(st *state) {
		delete(st.Inflight, k)
		st.Windows[k] = windowState{Status: statusUploaded, ULID: idStr, UploadedAt: now}
	}); err != nil {
		return false, err
	}
	s.dropAttempt(mint) // a kept block is not needed any more
	s.windows.WithLabelValues("recovered").Inc()
	s.logger.Info("in-flight upload was complete, window marked shipped", "ulid", idStr)
	return true, nil
}

func (s *Shipper) withoutReplicaLabels(l labels.Labels) labels.Labels {
	b := labels.NewBuilder(l)
	for _, n := range s.opts.ReplicaLabels {
		b.Del(n)
	}
	return b.Labels()
}

// scanBucket records the raw-resolution time ranges already in the bucket for
// this stream: blocks with exactly our external labels, and blocks the
// compactor produced by deduplicating replicas (see isDedupOf). Blocks of other
// replicas do not count (each replica ships its own data), nor do blocks
// marked for deletion (they are being replaced or expire). Unreadable metadata
// or marker state fails the scan (fail closed), with a bucketError if the
// bucket is the problem. Blocks created before the windows we could still build
// are skipped without reading them.
func (s *Shipper) scanBucket(ctx context.Context) (err error) {
	start, scannedAt := time.Now(), s.now()
	defer func() { s.scannedAt, s.scanErr = scannedAt, err }()
	horizon := floorTo(scannedAt-s.opts.Retention.Milliseconds(), s.dur())
	oldest := horizon - 24*time.Hour.Milliseconds() // allows for clock differences
	var ids []string
	if err := s.bkt.Iter(ctx, "", func(name string) error {
		name = strings.TrimSuffix(name, "/")
		if id, err := ulid.Parse(name); err == nil && int64(id.Time()) >= oldest {
			ids = append(ids, name)
		}
		return nil
	}); err != nil {
		return &bucketError{fmt.Errorf("iter bucket: %w", err)}
	}
	dedupLabels := s.withoutReplicaLabels(s.opts.ExternalLabels)

	var (
		mu       sync.Mutex
		covered  []interval
		marked   int
		firstErr error
		wg       sync.WaitGroup
		sem      = make(chan struct{}, 16)
	)
	for _, id := range ids {
		wg.Add(1)
		sem <- struct{}{}
		go func(id string) {
			defer wg.Done()
			defer func() { <-sem }()
			fail := func(err error) {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("block %s: %w", id, err)
				}
				mu.Unlock()
			}
			rc, err := s.bkt.Get(ctx, path.Join(id, blockbuilder.MetaFilename))
			if err != nil {
				if s.bkt.IsObjNotFoundErr(err) {
					return // partial upload or being deleted
				}
				fail(&bucketError{err})
				return
			}
			b, err := io.ReadAll(rc)
			rc.Close()
			if err != nil {
				fail(&bucketError{err})
				return
			}
			m, err := blockbuilder.ReadMeta(bytes.NewReader(b))
			if err != nil {
				fail(err)
				return
			}
			if m.MaxTime <= horizon || m.Thanos.Downsample.Resolution != 0 {
				return // only recent raw data can cover a window we would build
			}
			bl := labels.FromMap(m.Thanos.Labels)
			ours := labels.Equal(bl, s.opts.ExternalLabels)
			dedup := len(s.opts.ReplicaLabels) > 0 && s.isDedupOf(bl, dedupLabels)
			if !ours && !dedup {
				return
			}
			isMarked, err := s.bkt.Exists(ctx, path.Join(id, blockbuilder.DeletionMarkFilename))
			if err != nil {
				fail(&bucketError{err})
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if isMarked {
				marked++
				return
			}
			iv := interval{mint: m.MinTime, maxt: m.MaxTime, created: int64(ulid.MustParse(id).Time()), sources: m.Compaction.Sources}
			if ours {
				iv.sameStreamBlock = id
			}
			covered = append(covered, iv)
		}(id)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	slices.SortFunc(covered, func(a, b interval) int {
		return cmp.Or(cmp.Compare(a.mint, b.mint), cmp.Compare(b.maxt, a.maxt), cmp.Compare(a.created, b.created))
	})
	s.covered = covered
	s.logger.Info("bucket scanned", "blocks", len(ids), "covering_ours", len(covered), "marked_for_deletion", marked,
		"took", time.Since(start).Round(time.Millisecond))
	return nil
}

// isDedupOf reports whether block labels bl belong to the deduplicated stream
// the compactor produces from all replicas: replica labels removed, or, when no
// labels would be left, the first replica label set to "deduped" (Thanos'
// ReplicaLabelRemover). Raw blocks of other replicas do not qualify.
func (s *Shipper) isDedupOf(bl, dedupLabels labels.Labels) bool {
	if !labels.Equal(s.withoutReplicaLabels(bl), dedupLabels) {
		return false
	}
	for i, n := range s.opts.ReplicaLabels {
		v := bl.Get(n)
		if v == "" || (i == 0 && v == "deduped") {
			continue
		}
		return false // a specific replica's raw block
	}
	return true
}

// rescanLate repeats the bucket scan before a late window is shipped. Once newer
// windows are in the bucket, Compactor can merge them across a missing one, and
// a block uploaded into that range would overlap.
func (s *Shipper) rescanLate(ctx context.Context, w int64) error {
	now := s.now()
	if !s.opts.ScanBucket || now < s.dueAt(w+s.dur()) {
		return nil
	}
	err := s.scanErr
	if age := now - s.scannedAt; age < 0 || age >= rescanAfter.Milliseconds() { // < 0: the clock went back
		err = s.scanBucket(ctx)
	}
	if err != nil {
		return fmt.Errorf("scan bucket before shipping a late window: %w", err)
	}
	return nil
}

// mayBeMerging reports whether Compactor can be merging the blocks around the
// missing window [mint, maxt) at the moment. The bucket scan doesn't show that,
// and a block uploaded now wouldn't stop it: Compactor ignores new blocks for its
// --consistency-delay, and then halts because they overlap the merged block.
//
// This follows Compactor's planner, which never merges the newest block. It
// merges the blocks in a range once there is a newer block, or two if the first
// or last window of the range is missing.
func (s *Shipper) mayBeMerging(mint, maxt int64) bool {
	if !s.opts.ScanBucket {
		return false
	}
	const never = math.MaxInt64
	now := s.now()
	for _, r := range mergeRanges {
		start := floorTo(mint, r.Milliseconds())
		end := start + r.Milliseconds()
		// When there were blocks on both sides of the window, and at both ends of the range.
		before, after, first, last := int64(never), int64(never), int64(never), int64(never)
		newer := []int64{never, never}
		for _, iv := range s.covered {
			switch {
			case iv.sameStreamBlock == "":
				return false // the bucket has deduplicated blocks: overlaps are merged, see holds
			case iv.mint >= end:
				newer = append(newer, iv.created)
			case iv.mint >= start && iv.maxt <= mint:
				before = min(before, iv.created)
				if iv.mint == start {
					first = min(first, iv.created)
				}
			case iv.mint >= maxt && iv.maxt <= end:
				after = min(after, iv.created)
				if iv.maxt == end {
					last = min(last, iv.created)
				}
			}
		}
		slices.Sort(newer)
		ready := []int64{max(first, last, newer[0]), max(before, after, newer[1])}
		if start < s.scannedAt-s.opts.Retention.Milliseconds() { // older blocks weren't scanned: there may be some
			ready = append(ready, max(last, newer[0]), max(after, newer[1]))
		}
		for _, since := range ready {
			if now >= since && now-since < mergeWait.Milliseconds() {
				return true
			}
		}
	}
	return false
}

// holds reports whether block iv has the data of the window starting at w,
// which this state doesn't record as shipped. The block's time range doesn't
// tell: Compactor also merges blocks across a window that is missing.
func (s *Shipper) holds(iv interval, w int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if iv.sameStreamBlock == "" {
		// Merged from all replicas, so it can have only the other replicas'
		// data. If this replica never shipped the window, it still does:
		// deduplication includes vertical compaction, which merges the overlap.
		return s.dueAt(w) <= s.st.Since
	}
	if len(iv.sources) < 2 {
		return true // not merged, so there is no gap in it
	}
	// Every window with data has one source block. The sources we don't know must
	// be enough for the windows we don't know (see also checkForData).
	hasSource := func(id string) bool {
		return id != "" && slices.ContainsFunc(iv.sources, func(u ulid.ULID) bool { return u.String() == id })
	}
	unknownSources, unknownWindows := len(iv.sources), 0
	for x := floorTo(iv.mint, s.dur()); x < iv.maxt; x += s.dur() {
		hasData, checked := s.hasData[x]
		switch ws := s.st.Windows[key(x)]; {
		case ws.Status == statusEmpty || (checked && !hasData):
		case hasSource(ws.ULID):
			unknownSources--
		default:
			unknownWindows++
		}
	}
	return unknownSources >= unknownWindows
}

// checkForData asks VictoriaMetrics which windows of a merged block that the
// state doesn't know have no data, so that holds doesn't expect them in it.
// After a state loss, one empty window would make all others look missing.
func (s *Shipper) checkForData(ctx context.Context, iv interval) error {
	oldest := floorTo(s.now()-s.opts.Retention.Milliseconds(), s.dur()) + s.dur() // older data can be gone
	for x := max(floorTo(iv.mint, s.dur()), oldest); x < iv.maxt; x += s.dur() {
		if _, checked := s.hasData[x]; checked {
			continue
		}
		if status, _ := s.WindowStatus(x); status == statusUploaded || status == statusEmpty {
			continue
		}
		found, err := s.vm.HasSamples(ctx, x, x+s.dur()-1)
		if err != nil {
			return fmt.Errorf("check which windows of block %s have data: %w", iv.sameStreamBlock, err)
		}
		s.hasData[x] = found
	}
	return nil
}

// coverage is what the bucket has for a window.
type coverage struct {
	full    bool  // blocks have all of it
	created int64 // when the newest of those blocks became available (ms)
	// Otherwise, blocks with our external labels that a new block would overlap:
	conflict string    // has part of the window
	merged   *interval // was compacted across the window without having its data
}

func (c coverage) overlaps() bool { return c.conflict != "" || c.merged != nil }

func (s *Shipper) coverage(mint, maxt int64) coverage {
	var c coverage
	cur := mint
	for _, iv := range s.covered {
		if iv.mint >= maxt {
			break
		}
		if iv.maxt <= mint {
			continue
		}
		if !s.holds(iv, mint) {
			if iv.sameStreamBlock != "" {
				c.merged = &iv
			}
			continue
		}
		c.conflict = cmp.Or(c.conflict, iv.sameStreamBlock)
		if iv.mint > cur || iv.maxt <= cur {
			continue // a gap blocks full coverage, but keep looking for overlaps
		}
		cur = iv.maxt
		c.created = max(c.created, iv.created)
		if cur >= maxt {
			return coverage{full: true, created: c.created}
		}
	}
	return c
}

// windowDone reports whether a window's data no longer needs the StoreAPI.
func (s *Shipper) windowDone(ws windowState, ok bool, now int64) bool {
	if !ok {
		return false
	}
	switch ws.Status {
	case statusEmpty:
		return true
	case statusUploaded, statusCovered:
		return ws.UploadedAt == 0 || now-ws.UploadedAt >= s.opts.HandoffGrace.Milliseconds()
	}
	return false // abandoned: still in VM until retention
}

func inBucket(ws windowState, ok bool) bool {
	return ok && (ws.Status == statusUploaded || ws.Status == statusCovered || ws.Status == statusEmpty)
}

// firstWindowLocked is the first window that may still matter (s.mu held).
func (s *Shipper) firstWindowLocked(now int64) int64 {
	return max(s.st.Floor, floorTo(now-s.opts.Retention.Milliseconds(), s.dur()))
}

// OldestUnshipped returns the start (ms) of the oldest window, within VM
// retention, whose data is not yet reliably queryable from the bucket (not
// uploaded, abandoned, or in the bucket for less than HandoffGrace), or the
// start of the current window if all closed windows are done.
func (s *Shipper) OldestUnshipped() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, dur := s.now(), s.dur()
	if !s.bucketVerified {
		return now - s.opts.Retention.Milliseconds()
	}
	for w := s.firstWindowLocked(now); w+dur <= now; w += dur {
		ws, ok := s.st.Windows[key(w)]
		if !s.windowDone(ws, ok, now) {
			return w
		}
	}
	return floorTo(now, dur)
}

// oldestNotInBucket returns the start of the oldest closed window whose data is
// not in the bucket, or -1.
func (s *Shipper) oldestNotInBucket() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, dur := s.now(), s.dur()
	for w := s.firstWindowLocked(now); w+dur <= now; w += dur {
		if ws, ok := s.st.Windows[key(w)]; !inBucket(ws, ok) {
			return w
		}
	}
	return -1
}

func (s *Shipper) backoff(failures int) time.Duration {
	d := s.opts.Interval
	for i := 1; i < failures && d < s.opts.MaxBackoff; i++ {
		d *= 2
	}
	return min(d, s.opts.MaxBackoff)
}

func (s *Shipper) getAttempt(w int64) *attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.attempts[w]
	if a == nil {
		a = &attempt{}
		s.attempts[w] = a
	}
	return a
}

// dropAttempt forgets the retry state of a window and removes its kept block.
func (s *Shipper) dropAttempt(w int64) {
	s.mu.Lock()
	a := s.attempts[w]
	delete(s.attempts, w)
	s.mu.Unlock()
	if a != nil && a.block != nil {
		_ = os.RemoveAll(a.block.Dir)
	}
}

// unshipped returns the windows without a recorded outcome: those that can no
// longer be built, and those that are due.
func (s *Shipper) unshipped(now int64) (abandoned, todo []int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.catchUpCutoff(now)
	for w := s.st.Floor; s.dueAt(w) <= now; w += s.dur() {
		if _, ok := s.st.Windows[key(w)]; ok {
			continue
		}
		if w < cutoff {
			abandoned = append(abandoned, w)
		} else {
			todo = append(todo, w)
		}
	}
	return abandoned, todo
}

// recoverFromClockJump repairs state written while the clock was ahead.
func (s *Shipper) recoverFromClockJump(now int64) error {
	// Windows that haven't closed yet can't be done.
	early := func(k string, ws windowState) bool {
		w, err := strconv.ParseInt(k, 10, 64)
		return err == nil && w+s.dur() > now && (ws.Status == statusEmpty || ws.Status == statusAbandoned)
	}
	s.mu.Lock()
	next := s.st.clone()
	s.mu.Unlock()
	maps.DeleteFunc(next.Windows, early)
	switch {
	case next.Since > now: // the first start
		next.Since, next.Floor = now, floorTo(now-s.opts.InitialBackfill.Milliseconds(), s.dur())
	case next.Floor > now: // moved by prune: find out from the bucket what was shipped
		next.Floor = s.catchUpCutoff(now)
	}
	if len(next.Windows) == len(s.st.Windows) && next.Floor == s.st.Floor {
		return nil
	}
	s.logger.Warn("the clock went back: handling windows again that were recorded while it was ahead")
	return s.update(func(st *state) { *st = next })
}

// Sync ships all closed windows that are not shipped yet, oldest first.
func (s *Shipper) Sync(ctx context.Context) error {
	if err := s.ensureBucket(ctx); err != nil {
		return err
	}
	now, dur := s.now(), s.dur()
	if err := s.recoverFromClockJump(now); err != nil {
		return err
	}
	abandoned, todo := s.unshipped(now)
	// Windows that fell behind the catch-up cutoff without being shipped are
	// recorded (and counted) instead of silently skipped. They remain served by
	// the StoreAPI until VictoriaMetrics' retention removes them.
	if len(abandoned) > 0 {
		if err := s.update(func(st *state) {
			for _, w := range abandoned {
				st.Windows[key(w)] = windowState{Status: statusAbandoned}
			}
		}); err != nil {
			return err
		}
		for _, w := range abandoned {
			s.dropAttempt(w)
			s.windows.WithLabelValues("abandoned").Inc()
			s.logger.Error("window not shipped before the catch-up cutoff; it will be missing from the bucket",
				"window", time.UnixMilli(w).UTC().Format(time.RFC3339))
		}
	}

	pending := len(todo)
	s.pending.Set(float64(pending))
	if len(todo) > 0 && s.bucketRetryAt > now {
		s.updateGauges()
		return nil // object storage backoff
	}
	var firstErr error
	for _, w := range todo {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		a := s.getAttempt(w)
		if a.next > now {
			continue // backing off
		}
		if err := s.shipWindow(ctx, w, w+dur, a); err != nil {
			s.windows.WithLabelValues("failed").Inc()
			if firstErr == nil {
				firstErr = err
			}
			if be := (*bucketError)(nil); errors.As(err, &be) {
				// Object storage trouble: newer windows would fail the same way.
				s.bucketFailures++
				wait := s.backoff(s.bucketFailures)
				s.bucketRetryAt = s.now() + wait.Milliseconds()
				s.logger.Error("object storage error, pausing the shipper", "window", time.UnixMilli(w).UTC().Format(time.RFC3339),
					"consecutive_failures", s.bucketFailures, "retry_in", wait, "kept_block", a.block != nil, "err", err)
				break
			}
			a.failures++
			wait := s.backoff(a.failures)
			a.next = s.now() + wait.Milliseconds()
			s.logger.Error("shipping window failed", "window", time.UnixMilli(w).UTC().Format(time.RFC3339),
				"attempt", a.failures, "retry_in", wait, "err", err)
			continue
		}
		s.bucketFailures = 0
		s.dropAttempt(w)
		pending--
		s.pending.Set(float64(pending))
	}
	s.updateGauges()
	s.prune()
	return firstErr
}

func (s *Shipper) updateGauges() {
	now := s.now()
	if w := s.oldestNotInBucket(); w >= 0 {
		s.oldestAge.Set(float64(now-(w+s.dur())) / 1000)
	} else {
		s.oldestAge.Set(0)
	}
	s.storeStart.Set(float64(s.OldestUnshipped()) / 1000)
}

// prune removes outcomes that no longer matter. Every older window has one, so
// Floor moves along.
func (s *Shipper) prune() {
	horizon := floorTo(s.now()-s.opts.Retention.Milliseconds(), s.dur()) - 24*time.Hour.Milliseconds()
	stale := func(k string) bool {
		ms, err := strconv.ParseInt(k, 10, 64)
		return err != nil || ms < horizon
	}
	s.mu.Lock()
	n := 0
	for k := range s.st.Windows {
		if stale(k) {
			n++
		}
	}
	for k := range s.st.Inflight {
		if stale(k) {
			n++ // windows long past retention: nothing left to reconcile against
		}
	}
	s.mu.Unlock()
	if n > 0 {
		_ = s.update(func(st *state) {
			maps.DeleteFunc(st.Windows, func(k string, _ windowState) bool { return stale(k) })
			maps.DeleteFunc(st.Inflight, func(k string, _ string) bool { return stale(k) })
			st.Floor = max(st.Floor, floorTo(horizon+s.dur()-1, s.dur()))
		})
	}
}

// shipWindow ships [mint, maxt) unless the bucket already has it, or has blocks
// of this stream that a new block would overlap.
func (s *Shipper) shipWindow(ctx context.Context, mint, maxt int64, a *attempt) error {
	logger := s.logger.With("window", time.UnixMilli(mint).UTC().Format(time.RFC3339))
	k := key(mint)
	if err := s.rescanLate(ctx, mint); err != nil {
		return err
	}
	cov := s.coverage(mint, maxt)
	if cov.merged != nil {
		if err := s.checkForData(ctx, *cov.merged); err != nil {
			return err
		}
		cov = s.coverage(mint, maxt)
	}
	if !cov.full && !cov.overlaps() && s.mayBeMerging(mint, maxt) {
		return errors.New("Compactor may be merging the blocks around this late window; waiting for the result")
	}

	// 1. Resolve an earlier attempt that may have reached the bucket.
	s.mu.Lock()
	inflight := s.st.Inflight[k]
	s.mu.Unlock()
	if inflight != "" {
		if !cov.full && !cov.overlaps() && a.block != nil && a.block.ULID.String() == inflight {
			return s.upload(ctx, logger, mint, maxt, a) // same block, same ULID: idempotent
		}
		complete, err := s.reconcileOne(ctx, mint, inflight, !cov.full && cov.merged == nil)
		if err != nil {
			return &bucketError{fmt.Errorf("resolve in-flight block %s: %w", inflight, err)}
		}
		if complete {
			return nil
		}
	}

	// 2. Already in the bucket (from before a state reset, or compactor output)?
	if cov.full {
		logger.Info("window already covered by blocks in the bucket, skipping")
		if err := s.update(func(st *state) {
			st.Windows[k] = windowState{Status: statusCovered, UploadedAt: cov.created}
		}); err != nil {
			return err
		}
		s.windows.WithLabelValues("covered").Inc()
		return nil
	}
	if cov.merged != nil {
		if err := s.update(func(st *state) { st.Windows[k] = windowState{Status: statusAbandoned} }); err != nil {
			return err
		}
		s.windows.WithLabelValues("abandoned").Inc()
		logger.Error("Compactor merged the blocks around this window, but it isn't known to be in the merged block; not uploading it, because Compactor halts on overlapping blocks", "merged_block", cov.merged.sameStreamBlock)
		return nil
	}
	if cov.conflict != "" {
		return fmt.Errorf("block %s with the same external labels partially covers this window; refusing to upload an overlapping block; resolve the conflict and restart to rescan the bucket", cov.conflict)
	}

	// 3. Build (unless a block from a failed attempt is kept), persist the ULID, upload.
	if a.block == nil {
		format := s.exportFormat()
		build := func(format vm.ExportFormat) (*blockbuilder.Stats, error) {
			return blockbuilder.Build(ctx, logger, blockbuilder.Options{
				Dir:             s.opts.Dir,
				RunBufferBytes:  s.opts.RunBufferBytes,
				ExternalLabels:  s.opts.ExternalLabels,
				CoalesceSamples: s.opts.CoalesceSamples,
				Created:         time.UnixMilli(s.now()),
			}, mint, maxt, func(ctx context.Context, fn func(*vm.Series) error) error {
				return s.vm.ExportWindow(ctx, mint, maxt-1, format, fn)
			})
		}
		st, err := build(format)
		if format == vm.FormatNative && errors.Is(err, vm.ErrNativeFormat) {
			logger.Warn("native export unusable, using the JSON export from now on", "err", err)
			s.nativeFailed.Store(true)
			s.nativeFallbacks.Inc()
			format = vm.FormatJSON
			st, err = build(format)
		}
		if errors.Is(err, blockbuilder.ErrEmpty) {
			logger.Info("window has no samples")
			if err := s.update(func(st *state) { st.Windows[k] = windowState{Status: statusEmpty} }); err != nil {
				return err
			}
			s.windows.WithLabelValues("empty").Inc()
			return nil
		}
		if err != nil {
			return fmt.Errorf("build: %w", err)
		}
		s.phase.WithLabelValues("ingest").Observe(st.IngestDuration.Seconds())
		s.phase.WithLabelValues("write").Observe(st.WriteDuration.Seconds())
		logger.Info("built block", "ulid", st.ULID, "series", st.Series, "samples", st.Samples,
			"export_format", format, "fragments_coalesced", st.Coalesced, "fragments_merged", st.FragmentedSeries, "ingest", st.IngestDuration.Round(time.Millisecond), "write", st.WriteDuration.Round(time.Millisecond))
		s.mu.Lock()
		a.block = st
		s.mu.Unlock()
		// Compactor may have merged across a late window during the build.
		if err := s.rescanLate(ctx, mint); err != nil {
			return err
		}
		if cov := s.coverage(mint, maxt); cov.full || cov.overlaps() || s.mayBeMerging(mint, maxt) {
			return errors.New("the bucket got blocks around this window during the build; checking it again")
		}
	}
	id := a.block.ULID.String()
	if err := s.update(func(st *state) { st.Inflight[k] = id }); err != nil {
		return err
	}
	return s.upload(ctx, logger, mint, maxt, a)
}

// upload uploads the kept block of a window. On failure the block and the
// in-flight entry are kept, so a retry uploads the same ULID, resuming where
// the failed attempt stopped (also after a restart, see adoptKeptBlocks).
func (s *Shipper) upload(ctx context.Context, logger *slog.Logger, mint, maxt int64, a *attempt) error {
	st := a.block
	id := st.ULID.String()
	uctx, done := s.uploadContext(ctx, logger, id)
	defer done()
	t0 := time.Now()
	skipped, err := blockbuilder.Upload(uctx, logger, s.bkt, st.Dir)
	s.resumedBytes.Add(float64(skipped))
	if err != nil {
		// The response may have been lost after meta.json was stored.
		complete, exErr := s.bkt.Exists(uctx, path.Join(id, blockbuilder.MetaFilename))
		switch {
		case exErr != nil:
			return &bucketError{fmt.Errorf("upload %s: %v; existence check failed too: %w", id, err, exErr)}
		case !complete:
			if _, _, lerr := blockbuilder.LoadBlock(st.Dir); lerr != nil {
				// Not the bucket's fault, and retrying the same files can't work.
				s.mu.Lock()
				a.block = nil
				s.mu.Unlock()
				_ = os.RemoveAll(st.Dir)
				return fmt.Errorf("upload %s: local block is damaged, building it again: %w", id, lerr)
			}
			return &bucketError{fmt.Errorf("upload %s: %w", id, err)}
		}
		logger.Warn("upload reported an error but the block is complete in the bucket", "ulid", id, "err", err)
	}
	s.phase.WithLabelValues("upload").Observe(time.Since(t0).Seconds())
	logger.Info("uploaded block", "ulid", id, "series", st.Series, "samples", st.Samples, "upload", time.Since(t0).Round(time.Millisecond))

	now, k := s.now(), key(mint)
	if err := s.update(func(stt *state) {
		delete(stt.Inflight, k)
		stt.Windows[k] = windowState{Status: statusUploaded, ULID: id, UploadedAt: now}
	}); err != nil {
		return err // the in-flight entry stays; the next attempt reconciles it
	}
	s.windows.WithLabelValues("uploaded").Inc()
	s.lastWindow.Set(float64(maxt) / 1000)
	s.lastSuccess.SetToCurrentTime()
	s.blockSeries.Set(float64(st.Series))
	s.blockSamples.Set(float64(st.Samples))
	return nil
}

// uploadContext returns the context of an upload. When ctx is cancelled (the
// bridge shuts down), the upload continues for ShutdownUploadTimeout before it
// is cancelled too. done must be called when the upload returns.
func (s *Shipper) uploadContext(ctx context.Context, logger *slog.Logger, id string) (uctx context.Context, done func()) {
	grace := s.opts.ShutdownUploadTimeout
	if grace <= 0 {
		return ctx, func() {}
	}
	uctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var (
		mu    sync.Mutex
		timer *time.Timer
	)
	stop := context.AfterFunc(ctx, func() {
		logger.Info("shutting down: letting the upload in progress finish", "ulid", id, "timeout", grace)
		mu.Lock()
		timer = time.AfterFunc(grace, cancel)
		mu.Unlock()
	})
	return uctx, func() {
		stop()
		mu.Lock()
		if timer != nil {
			timer.Stop()
		}
		mu.Unlock()
		cancel()
	}
}

// exportFormat is the configured format, or JSON after a native export failed.
func (s *Shipper) exportFormat() vm.ExportFormat {
	f := cmp.Or(s.opts.ExportFormat, vm.FormatNative)
	if f == vm.FormatNative && s.nativeFailed.Load() {
		return vm.FormatJSON
	}
	return f
}

// InBucket reports whether the window starting at windowStart (ms) is in the
// bucket, whether this replica uploaded it or existing blocks cover it.
func (s *Shipper) InBucket(windowStart int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws, ok := s.st.Windows[key(windowStart)]
	return s.bucketVerified && ok && (ws.Status == statusUploaded || ws.Status == statusCovered)
}

// UploadedWindow reports whether this shipper uploaded a block for the window.
// Coverage by other blocks does not establish that they use the same chunk cuts.
func (s *Shipper) UploadedWindow(windowStart int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bucketVerified && s.st.Windows[key(windowStart)].Status == statusUploaded
}

// WindowStatus returns the recorded status of a window (for tests/debugging).
func (s *Shipper) WindowStatus(mint int64) (status, ulid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.st.Windows[key(mint)]
	return ws.Status, ws.ULID
}
