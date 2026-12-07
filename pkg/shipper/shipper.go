// Package shipper periodically turns closed time windows from VictoriaMetrics
// into TSDB blocks and uploads them to object storage, like the Thanos sidecar
// shipper does for Prometheus blocks.
//
// Guarantees it aims for (see shipper_test.go):
//   - at most one block per window and replica, also when an upload response is
//     lost or the process crashes mid-upload (in-flight ULIDs are persisted and
//     reconciled against the bucket);
//   - never skip a window silently (windows that can no longer be shipped are
//     recorded as abandoned and counted);
//   - the StoreAPI keeps serving a window until it has been in the bucket for a
//     grace period (Store Gateway sync + Query endpoint refresh).
package shipper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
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
	BlockDuration   time.Duration // window size, 2h like Prometheus
	UploadDelay     time.Duration // wait after window end before building (late samples)
	InitialBackfill time.Duration // on first start, also ship windows this far back
	MaxCatchUp      time.Duration // never build windows older than this (must be < Retention)
	Retention       time.Duration // VictoriaMetrics retention
	HandoffGrace    time.Duration // keep serving a window via StoreAPI this long after upload
	Interval        time.Duration // how often to check for closed windows
	Dir             string        // working dir (builds + state file); should be on a PVC
	RunBufferBytes  int
	ExternalLabels  labels.Labels
	ReplicaLabels   []string // external label names Thanos deduplicates on (e.g. prometheus_replica)
	ScanBucket      bool     // scan bucket metas on start to avoid overlapping uploads
	// ExportShards splits each window export by metric name to bound
	// VictoriaMetrics' memory. 0 = auto (about SeriesPerShard series each).
	ExportShards   int
	SeriesPerShard int
	Now            func() time.Time // for tests
}

const (
	statusUploaded  = "uploaded"
	statusEmpty     = "empty"
	statusCovered   = "covered-in-bucket"
	statusAbandoned = "abandoned"
)

type windowState struct {
	Status     string `json:"status"`
	ULID       string `json:"ulid,omitempty"`
	UploadedAt int64  `json:"uploaded_at,omitempty"` // ms
}

type state struct {
	Version int `json:"version"`
	// Floor is the first window start (ms) this shipper is responsible for.
	Floor   int64                  `json:"floor"`
	Windows map[string]windowState `json:"windows"`
	// Inflight maps window start to the ULID being uploaded (crash/lost-response recovery).
	Inflight map[string]string `json:"inflight,omitempty"`
	// Shipped is the version 1 format, migrated on load.
	Shipped map[string]string `json:"shipped,omitempty"`
}

type interval struct{ mint, maxt int64 }

// Shipper uploads blocks built from VictoriaMetrics.
type Shipper struct {
	logger log.Logger
	vm     *vm.Client
	bkt    objstore.Bucket
	opts   Options

	mu         sync.Mutex
	st         state
	covered    []interval
	lastSeries int64

	windows      *prometheus.CounterVec
	lastWindow   prometheus.Gauge
	lastSuccess  prometheus.Gauge
	pending      prometheus.Gauge
	oldestAge    prometheus.Gauge
	phase        *prometheus.HistogramVec
	blockSeries  prometheus.Gauge
	blockSamples prometheus.Gauge
}

// New creates a shipper and loads its state file.
func New(logger log.Logger, c *vm.Client, bkt objstore.Bucket, opts Options, reg prometheus.Registerer) (*Shipper, error) {
	if opts.BlockDuration <= 0 || opts.BlockDuration%time.Minute != 0 {
		return nil, fmt.Errorf("invalid block duration %s", opts.BlockDuration)
	}
	if opts.Interval <= 0 {
		opts.Interval = time.Minute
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
		logger: logger, vm: c, bkt: bkt, opts: opts,
		windows: f.NewCounterVec(prometheus.CounterOpts{
			Name: "vmbridge_shipper_windows_total",
			Help: "Processed windows by result (uploaded, empty, covered, failed, abandoned, recovered).",
		}, []string{"result"}),
		lastWindow: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_uploaded_window_end_timestamp_seconds", Help: "End of the most recent uploaded window.",
		}),
		lastSuccess: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_last_success_timestamp_seconds", Help: "Time of the last successful upload.",
		}),
		pending: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_pending_windows", Help: "Closed windows not yet shipped.",
		}),
		oldestAge: f.NewGauge(prometheus.GaugeOpts{
			Name: "vmbridge_shipper_oldest_unshipped_window_age_seconds",
			Help: "Time since the end of the oldest closed window that is not in the bucket (0 = none). Alert well before max-catch-up.",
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
	}
	if err := s.loadState(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Shipper) now() int64 { return s.opts.Now().UnixMilli() }

func (s *Shipper) dur() int64 { return s.opts.BlockDuration.Milliseconds() }

func (s *Shipper) statePath() string { return filepath.Join(s.opts.Dir, "vmbridge-shipper.json") }

func (s *Shipper) loadState() error {
	s.st = state{Version: 2, Windows: map[string]windowState{}, Inflight: map[string]string{}}
	b, err := os.ReadFile(s.statePath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, &s.st); err != nil {
		return fmt.Errorf("parse shipper state: %w", err)
	}
	if s.st.Windows == nil {
		s.st.Windows = map[string]windowState{}
	}
	if s.st.Inflight == nil {
		s.st.Inflight = map[string]string{}
	}
	for k, v := range s.st.Shipped { // version 1
		ws := windowState{Status: v}
		if _, err := ulid.Parse(v); err == nil {
			ws = windowState{Status: statusUploaded, ULID: v}
		}
		s.st.Windows[k] = ws
	}
	s.st.Shipped = nil
	s.st.Version = 2
	return nil
}

// saveStateLocked persists the state; s.mu must be held.
func (s *Shipper) saveStateLocked() error {
	b, err := json.MarshalIndent(s.st, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.statePath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.statePath())
}

func (s *Shipper) update(fn func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn()
	return s.saveStateLocked()
}

func key(ms int64) string { return strconv.FormatInt(ms, 10) }

func floorTo(ms, step int64) int64 {
	q := ms / step
	if ms%step != 0 && ms < 0 {
		q--
	}
	return q * step
}

// Prepare runs the start-up steps: local cleanup, in-flight reconciliation and
// the bucket scan. Run calls it; it is exported for tests.
func (s *Shipper) Prepare(ctx context.Context) error {
	if err := blockbuilder.CleanupWorkDirs(s.opts.Dir); err != nil {
		level.Warn(s.logger).Log("msg", "cleanup of old build dirs failed", "err", err)
	}
	if err := s.reconcileInflight(ctx); err != nil {
		return fmt.Errorf("reconcile in-flight uploads: %w", err)
	}
	if s.opts.ScanBucket {
		if err := s.scanBucket(ctx); err != nil {
			return fmt.Errorf("scan bucket: %w", err)
		}
	}
	return nil
}

// Run blocks until ctx is cancelled.
func (s *Shipper) Run(ctx context.Context) error {
	for {
		err := s.Prepare(ctx)
		if err == nil {
			break
		}
		level.Error(s.logger).Log("msg", "shipper start-up failed, retrying (nothing is shipped until it succeeds)", "err", err)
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
			level.Warn(s.logger).Log("msg", "shipper sync failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// reconcileInflight resolves uploads interrupted by a crash or a lost response:
// a block whose meta.json exists is complete; anything else is a partial upload.
func (s *Shipper) reconcileInflight(ctx context.Context) error {
	s.mu.Lock()
	inflight := make(map[string]string, len(s.st.Inflight))
	for k, v := range s.st.Inflight {
		inflight[k] = v
	}
	s.mu.Unlock()
	for w, idStr := range inflight {
		id, err := ulid.Parse(idStr)
		if err != nil {
			continue
		}
		complete, err := s.bkt.Exists(ctx, path.Join(idStr, blockbuilder.MetaFilename))
		if err != nil {
			return err
		}
		if !complete {
			if err := blockbuilder.DeletePartial(ctx, s.bkt, id); err != nil {
				level.Warn(s.logger).Log("msg", "could not delete partial upload", "ulid", idStr, "err", err)
			}
		}
		ms, _ := strconv.ParseInt(w, 10, 64)
		if err := s.update(func() {
			delete(s.st.Inflight, w)
			if complete {
				s.st.Windows[w] = windowState{Status: statusUploaded, ULID: idStr, UploadedAt: s.now()}
				s.covered = append(s.covered, interval{ms, ms + s.dur()})
			}
		}); err != nil {
			return err
		}
		if complete {
			s.windows.WithLabelValues("recovered").Inc()
			level.Info(s.logger).Log("msg", "in-flight upload was complete, window marked shipped", "ulid", idStr)
		}
	}
	return nil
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
// compactor produced by deduplicating replicas (see isDedupOf).
// Blocks of other replicas do not count: each replica ships its own data.
// Unreadable metadata fails the scan (fail closed).
func (s *Shipper) scanBucket(ctx context.Context) error {
	start := time.Now()
	var ids []string
	if err := s.bkt.Iter(ctx, "", func(name string) error {
		name = strings.TrimSuffix(name, "/")
		if _, err := ulid.Parse(name); err == nil {
			ids = append(ids, name)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("iter bucket: %w", err)
	}
	dedupLabels := s.withoutReplicaLabels(s.opts.ExternalLabels)

	var (
		mu       sync.Mutex
		covered  []interval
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
				fail(err)
				return
			}
			m, err := blockbuilder.ReadMeta(rc)
			rc.Close()
			if err != nil {
				fail(err)
				return
			}
			if m.Thanos.Downsample.Resolution != 0 {
				return // downsampled data doesn't replace raw data
			}
			bl := labels.FromMap(m.Thanos.Labels)
			ours := labels.Equal(bl, s.opts.ExternalLabels)
			dedup := len(s.opts.ReplicaLabels) > 0 && s.isDedupOf(bl, dedupLabels)
			if ours || dedup {
				mu.Lock()
				covered = append(covered, interval{m.MinTime, m.MaxTime})
				mu.Unlock()
			}
		}(id)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	s.mu.Lock()
	s.covered = covered
	s.mu.Unlock()
	level.Info(s.logger).Log("msg", "bucket scanned", "blocks", len(ids), "covering_ours", len(covered), "took", time.Since(start).Round(time.Millisecond))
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

// isCovered reports whether [mint, maxt) is entirely covered by blocks in the bucket.
func (s *Shipper) isCovered(mint, maxt int64) bool {
	s.mu.Lock()
	ivs := slices.Clone(s.covered)
	s.mu.Unlock()
	slices.SortFunc(ivs, func(a, b interval) int {
		switch {
		case a.mint < b.mint:
			return -1
		case a.mint > b.mint:
			return 1
		}
		return 0
	})
	cur := mint
	for _, iv := range ivs {
		if iv.maxt <= cur {
			continue
		}
		if iv.mint > cur {
			return false
		}
		cur = iv.maxt
		if cur >= maxt {
			return true
		}
	}
	return cur >= maxt
}

// windowDone reports whether a window's data no longer needs the StoreAPI.
func (s *Shipper) windowDone(ws windowState, ok bool, now int64) bool {
	if !ok {
		return false
	}
	switch ws.Status {
	case statusEmpty, statusCovered:
		return true
	case statusUploaded:
		return ws.UploadedAt == 0 || now-ws.UploadedAt >= s.opts.HandoffGrace.Milliseconds()
	}
	return false // abandoned: still in VM until retention
}

// OldestUnshipped returns the start (ms) of the oldest window, within VM
// retention, whose data is not yet reliably queryable from the bucket (not
// uploaded, abandoned, or uploaded less than HandoffGrace ago), or the start
// of the current window if all closed windows are done.
func (s *Shipper) OldestUnshipped() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now, dur := s.now(), s.dur()
	start := max(s.st.Floor, floorTo(now-s.opts.Retention.Milliseconds(), dur))
	if s.st.Floor == 0 {
		start = floorTo(now-s.opts.InitialBackfill.Milliseconds(), dur)
	}
	for w := start; w+dur <= now; w += dur {
		ws, ok := s.st.Windows[key(w)]
		if !s.windowDone(ws, ok, now) {
			return w
		}
	}
	return floorTo(now, dur)
}

// Sync ships all closed windows that are not shipped yet, oldest first.
func (s *Shipper) Sync(ctx context.Context) error {
	now, dur := s.now(), s.dur()
	lastStart := floorTo(now-s.opts.UploadDelay.Milliseconds()-dur, dur)

	s.mu.Lock()
	if s.st.Floor == 0 {
		s.st.Floor = floorTo(now-s.opts.InitialBackfill.Milliseconds(), dur)
		if err := s.saveStateLocked(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	cutoff := s.st.Floor
	if s.opts.MaxCatchUp > 0 {
		cutoff = max(cutoff, floorTo(now-s.opts.MaxCatchUp.Milliseconds(), dur)+dur)
	}
	// Windows that fell behind the catch-up cutoff without being shipped are
	// recorded (and counted) instead of silently skipped. They remain served by
	// the StoreAPI until VictoriaMetrics' retention removes them.
	var abandoned []int64
	for w := max(s.st.Floor, floorTo(now-s.opts.Retention.Milliseconds(), dur)); w < cutoff; w += dur {
		if _, ok := s.st.Windows[key(w)]; !ok {
			s.st.Windows[key(w)] = windowState{Status: statusAbandoned}
			abandoned = append(abandoned, w)
		}
	}
	var todo []int64
	for w := cutoff; w <= lastStart; w += dur {
		if _, ok := s.st.Windows[key(w)]; !ok {
			todo = append(todo, w)
		}
	}
	if len(abandoned) > 0 {
		_ = s.saveStateLocked()
	}
	s.mu.Unlock()
	for _, w := range abandoned {
		s.windows.WithLabelValues("abandoned").Inc()
		level.Error(s.logger).Log("msg", "window not shipped before the catch-up cutoff; it will be missing from the bucket",
			"window", time.UnixMilli(w).UTC().Format(time.RFC3339))
	}

	s.pending.Set(float64(len(todo)))
	var firstErr error
	for i, w := range todo {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.shipWindow(ctx, w, w+dur); err != nil {
			s.windows.WithLabelValues("failed").Inc()
			level.Error(s.logger).Log("msg", "shipping window failed", "window", time.UnixMilli(w).UTC().Format(time.RFC3339), "err", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		s.pending.Set(float64(len(todo) - i - 1))
	}
	s.updateOldestAge()
	s.prune()
	return firstErr
}

func (s *Shipper) updateOldestAge() {
	w := s.OldestUnshipped()
	if end := w + s.dur(); end <= s.now() {
		s.oldestAge.Set(float64(s.now()-end) / 1000)
	} else {
		s.oldestAge.Set(0)
	}
}

func (s *Shipper) prune() {
	s.mu.Lock()
	defer s.mu.Unlock()
	horizon := s.now() - s.opts.Retention.Milliseconds() - 24*time.Hour.Milliseconds()
	changed := false
	for k := range s.st.Windows {
		if ms, err := strconv.ParseInt(k, 10, 64); err != nil || ms < horizon {
			delete(s.st.Windows, k)
			changed = true
		}
	}
	if changed {
		_ = s.saveStateLocked()
	}
}

func (s *Shipper) shipWindow(ctx context.Context, mint, maxt int64) error {
	logger := log.With(s.logger, "window", time.UnixMilli(mint).UTC().Format(time.RFC3339))
	if s.isCovered(mint, maxt) {
		level.Info(logger).Log("msg", "window already covered by blocks in the bucket, skipping")
		s.windows.WithLabelValues("covered").Inc()
		return s.update(func() { s.st.Windows[key(mint)] = windowState{Status: statusCovered} })
	}

	shards := s.shards(ctx)
	st, err := blockbuilder.Build(ctx, logger, blockbuilder.Options{
		Dir:            s.opts.Dir,
		RunBufferBytes: s.opts.RunBufferBytes,
		ExternalLabels: s.opts.ExternalLabels,
	}, mint, maxt, func(ctx context.Context, fn func(*vm.Series) error) error {
		return s.vm.ExportWindowSharded(ctx, mint, maxt-1, shards, fn)
	})
	if errors.Is(err, blockbuilder.ErrEmpty) {
		level.Info(logger).Log("msg", "window has no samples")
		s.windows.WithLabelValues("empty").Inc()
		return s.update(func() { s.st.Windows[key(mint)] = windowState{Status: statusEmpty} })
	}
	if err != nil {
		return fmt.Errorf("build: %w", err)
	}
	defer os.RemoveAll(st.Dir)
	s.phase.WithLabelValues("ingest").Observe(st.IngestDuration.Seconds())
	s.phase.WithLabelValues("write").Observe(st.WriteDuration.Seconds())

	// Persist the ULID before uploading, so a crash or a lost response can be reconciled.
	id := st.ULID.String()
	if err := s.update(func() { s.st.Inflight[key(mint)] = id }); err != nil {
		return err
	}
	t0 := time.Now()
	if err := blockbuilder.Upload(ctx, logger, s.bkt, st.Dir); err != nil {
		// The response may have been lost after meta.json was stored.
		complete, exErr := s.bkt.Exists(ctx, path.Join(id, blockbuilder.MetaFilename))
		if exErr != nil || !complete {
			if exErr == nil {
				if derr := blockbuilder.DeletePartial(ctx, s.bkt, st.ULID); derr != nil {
					level.Warn(logger).Log("msg", "could not delete partial upload", "ulid", id, "err", derr)
				}
				_ = s.update(func() { delete(s.st.Inflight, key(mint)) })
			}
			// If Exists failed, the in-flight entry stays and is reconciled on start-up.
			return fmt.Errorf("upload %s: %w", id, err)
		}
		level.Warn(logger).Log("msg", "upload reported an error but the block is complete in the bucket", "ulid", id, "err", err)
	}
	s.phase.WithLabelValues("upload").Observe(time.Since(t0).Seconds())
	level.Info(logger).Log("msg", "uploaded block", "ulid", id, "series", st.Series, "samples", st.Samples, "upload", time.Since(t0).Round(time.Millisecond))

	if err := s.update(func() {
		delete(s.st.Inflight, key(mint))
		s.st.Windows[key(mint)] = windowState{Status: statusUploaded, ULID: id, UploadedAt: s.now()}
		s.covered = append(s.covered, interval{mint, maxt})
		s.lastSeries = int64(st.Series)
	}); err != nil {
		return err
	}
	s.windows.WithLabelValues("uploaded").Inc()
	s.lastWindow.Set(float64(maxt) / 1000)
	s.lastSuccess.SetToCurrentTime()
	s.blockSeries.Set(float64(st.Series))
	s.blockSamples.Set(float64(st.Samples))
	return nil
}

// shards decides how many metric-name shards to export a window in.
func (s *Shipper) shards(ctx context.Context) int {
	if s.opts.ExportShards > 0 {
		return s.opts.ExportShards
	}
	per := int64(s.opts.SeriesPerShard)
	if per <= 0 {
		per = 1_000_000
	}
	s.mu.Lock()
	n := s.lastSeries
	s.mu.Unlock()
	if n == 0 {
		// No block built yet: total known series is an upper bound (includes churn).
		if c, err := s.vm.SeriesCount(ctx); err == nil {
			n = c
		}
	}
	return int(max(1, (n+per-1)/per))
}

// WindowStatus returns the recorded status of a window (for tests/debugging).
func (s *Shipper) WindowStatus(mint int64) (status, ulid string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.st.Windows[key(mint)]
	return ws.Status, ws.ULID
}
