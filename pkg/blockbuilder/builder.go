// Package blockbuilder builds Thanos-compatible TSDB blocks from a stream of
// series without holding the whole block in memory.
//
// Prometheus' index writer requires series in sorted label order, and chunk
// references that increase in that same order. Series arrive from
// VictoriaMetrics in arbitrary order (and possibly in fragments), so they go
// through an external sort (pkg/extsort): chunks are encoded on arrival,
// buffered, spilled in sorted runs, and merged; symbols are merged the same way.
// Peak memory is roughly RunBufferBytes plus the index writer's symbol table.
package blockbuilder

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"

	"github.com/Droppers/vm-thanos-bridge/pkg/extsort"
	"github.com/Droppers/vm-thanos-bridge/pkg/nativehist"
	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// SourceVMBridge marks blocks produced by this bridge in meta.json.
const SourceVMBridge = "vm-bridge"

// ErrEmpty is returned when the window contains no samples.
var ErrEmpty = errors.New("no samples in window")

// Options configures a build.
type Options struct {
	// Dir is the working directory. The block ends up in Dir/<ULID>.
	Dir string
	// RunBufferBytes is the in-memory buffer size before spilling a sorted run.
	RunBufferBytes int
	// ExternalLabels go into the Thanos section of meta.json.
	ExternalLabels labels.Labels
	// Source is written to meta.json (defaults to SourceVMBridge).
	Source string
	// CoalesceSamples is the sample budget for joining a series' fragments
	// before encoding (0 = DefaultCoalesceSamples, negative = off).
	CoalesceSamples int
	// NativeHistograms are the vmrange histogram layouts also written as
	// native histograms (see package nativehist); 0 disables it.
	NativeHistograms nativehist.Layouts
	// HistogramBases lists the histograms with vmrange buckets in [mint, maxt]
	// (required with NativeHistograms).
	HistogramBases func(ctx context.Context, mint, maxt int64) (map[string]struct{}, error)
	// HistogramMetrics counts the conversions (may be nil).
	HistogramMetrics *nativehist.Metrics
}

// ExportFunc streams all series of the window into fn.
type ExportFunc func(ctx context.Context, fn func(*vm.Series) error) error

// DefaultCoalesceSamples is the default sample budget for joining a series'
// fragments before encoding (16 bytes per sample: 32 MiB).
const DefaultCoalesceSamples = 2 << 20

// Stats describes a built block.
type Stats struct {
	ULID             ulid.ULID
	Dir              string
	MinTime, MaxTime int64
	Series           uint64
	Chunks           uint64
	Samples          uint64 // float and histogram samples
	HistogramSamples uint64
	HistogramSeries  int // native histograms rebuilt from vmrange buckets
	Runs             int
	// FragmentedSeries counts fragments of series (VictoriaMetrics exports
	// storage blocks) that were merged in the external sort, Coalesced those
	// joined before encoding.
	FragmentedSeries int
	Coalesced        int
	IngestDuration   time.Duration
	WriteDuration    time.Duration
}

// Build builds a block for [mint, maxt) (maxt exclusive, like TSDB block meta).
func Build(ctx context.Context, logger *slog.Logger, opts Options, mint, maxt int64, export ExportFunc) (*Stats, error) {
	if opts.RunBufferBytes <= 0 {
		opts.RunBufferBytes = 64 << 20
	}
	if opts.Source == "" {
		opts.Source = SourceVMBridge
	}
	if opts.ExternalLabels.IsEmpty() {
		return nil, errors.New("external labels are required for Thanos blocks")
	}

	id := ulid.MustNew(ulid.Now(), rand.Reader)
	workDir := filepath.Join(opts.Dir, id.String()+".work")
	runDir := filepath.Join(workDir, "runs")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, err
	}
	defer os.RemoveAll(workDir)

	st := &Stats{ULID: id, MinTime: mint, MaxTime: maxt}

	// Phase 1: ingest (encode + buffer/spill sorted runs).
	t0 := time.Now()
	sorter := extsort.NewWithContext(ctx, runDir, opts.RunBufferBytes, true)
	sorter.ChunkWindow = maxt - mint // chunks are cut exactly like the StoreAPI cuts them for this window
	var asm *nativehist.Assembler
	if opts.NativeHistograms != 0 {
		// Without the list the block would lack native histograms the StoreAPI
		// served: fail, the window is retried.
		bases, err := opts.HistogramBases(ctx, mint, maxt-1)
		if err != nil {
			return nil, fmt.Errorf("list vmrange histograms: %w", err)
		}
		if len(bases) > 0 {
			asm = nativehist.NewAssembler(ctx, opts.NativeHistograms, bases, filepath.Join(workDir, "histograms"), opts.RunBufferBytes, sorter.ChunkWindow)
			defer asm.Close()
		}
	}
	add := func(lbls labels.Labels, ts []int64, vs []float64) error {
		if asm != nil {
			if err := asm.Offer(lbls, ts, vs); err != nil {
				return err
			}
		}
		return sorter.Add(extsort.Record{Labels: lbls, Chunks: xorchunk.EncodeWindows(nil, ts, vs, xorchunk.MaxSamplesPerChunk, sorter.ChunkWindow)})
	}
	var co *extsort.Coalescer
	if opts.CoalesceSamples >= 0 {
		co = extsort.NewCoalescer(cmp.Or(opts.CoalesceSamples, DefaultCoalesceSamples), add)
	}
	err := export(ctx, func(s *vm.Series) error {
		ts, vs := clip(s.Timestamps, s.Values, mint, maxt)
		if len(ts) == 0 {
			return nil
		}
		if co != nil {
			return co.Add(s.Labels, ts, vs)
		}
		return add(s.Labels, ts, vs)
	})
	if err == nil && co != nil {
		err = co.Flush()
		st.Coalesced = co.Joined
	}
	if err != nil {
		return nil, fmt.Errorf("export window: %w", err)
	}
	if asm != nil {
		err := asm.Finish(func(h labels.Labels, chks []xorchunk.Chunk, _ int) error {
			st.HistogramSeries++
			return sorter.Add(extsort.Record{Labels: h, Chunks: chks})
		})
		opts.HistogramMetrics.Observe("shipper", asm.Stats)
		if err != nil {
			return nil, fmt.Errorf("build native histograms: %w", err)
		}
	}
	st.IngestDuration = time.Since(t0)
	if sorter.Records == 0 {
		return st, ErrEmpty
	}

	// Phase 2: merge into chunks + index.
	t1 := time.Now()
	blockTmp := filepath.Join(workDir, id.String())
	if err := writeBlock(ctx, blockTmp, sorter, st); err != nil {
		return nil, err
	}
	st.Runs = sorter.Runs()
	st.FragmentedSeries = sorter.Fragments

	meta := &Meta{
		ULID:    id,
		MinTime: mint,
		MaxTime: maxt,
		Version: 1,
		Stats: MetaStats{NumSeries: st.Series, NumChunks: st.Chunks, NumSamples: st.Samples,
			NumFloatSamples: st.Samples - st.HistogramSamples, NumHistogramSamples: st.HistogramSamples},
		Compaction: MetaCompaction{Level: 1, Sources: []ulid.ULID{id}},
	}
	meta.Thanos.Version = 1
	meta.Thanos.Labels = opts.ExternalLabels.Map()
	meta.Thanos.Source = opts.Source
	if err := writeMeta(blockTmp, meta); err != nil {
		return nil, fmt.Errorf("write meta: %w", err)
	}
	final := filepath.Join(opts.Dir, id.String())
	if err := os.Rename(blockTmp, final); err != nil {
		return nil, err
	}
	st.Dir = final
	st.WriteDuration = time.Since(t1)
	logger.Info("built block", "ulid", id, "mint", time.UnixMilli(mint).UTC(), "maxt", time.UnixMilli(maxt).UTC(),
		"series", st.Series, "chunks", st.Chunks, "samples", st.Samples, "native_histograms", st.HistogramSeries, "runs", st.Runs, "fragmented", st.FragmentedSeries, "coalesced", st.Coalesced,
		"ingest", st.IngestDuration.Round(time.Millisecond), "write", st.WriteDuration.Round(time.Millisecond))
	return st, nil
}

// clip restricts samples to [mint, maxt).
func clip(ts []int64, vs []float64, mint, maxt int64) ([]int64, []float64) {
	lo, _ := slices.BinarySearch(ts, mint)
	hi, _ := slices.BinarySearch(ts, maxt)
	return ts[lo:hi], vs[lo:hi]
}

func writeBlock(ctx context.Context, dir string, sorter *extsort.Sorter, st *Stats) (err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	chunkw, err := chunks.NewWriter(filepath.Join(dir, ChunksDirname))
	if err != nil {
		return fmt.Errorf("chunk writer: %w", err)
	}
	defer func() {
		if cerr := chunkw.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
	indexw, err := index.NewWriter(ctx, filepath.Join(dir, IndexFilename))
	if err != nil {
		return fmt.Errorf("index writer: %w", err)
	}
	defer func() {
		if cerr := indexw.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()

	if err := sorter.Symbols(indexw.AddSymbol); err != nil {
		return fmt.Errorf("add symbols: %w", err)
	}

	var ref storage.SeriesRef
	metas := make([]chunks.Meta, 0, 8)
	return sorter.Iterate(func(rec extsort.Record) error {
		if ref%10000 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		metas = metas[:0]
		for _, c := range rec.Chunks {
			ch, err := chunkenc.FromData(c.Encoding(), c.Data)
			if err != nil {
				return err
			}
			metas = append(metas, chunks.Meta{Chunk: ch, MinTime: c.MinTime, MaxTime: c.MaxTime})
			st.Samples += uint64(ch.NumSamples())
			if c.Encoding() != chunkenc.EncXOR {
				st.HistogramSamples += uint64(ch.NumSamples())
			}
		}
		if err := chunkw.WriteChunks(metas...); err != nil {
			return fmt.Errorf("write chunks: %w", err)
		}
		if err := indexw.AddSeries(ref, rec.Labels, metas...); err != nil {
			return fmt.Errorf("add series %s: %w", rec.Labels, err)
		}
		ref++
		st.Series++
		st.Chunks += uint64(len(metas))
		return nil
	})
}

// CleanupWorkDirs removes leftovers of interrupted builds: work dirs and
// completed block dirs (a crash between building and the post-upload cleanup
// leaves those behind; their windows are rebuilt or reconciled by the shipper).
// Block dirs for which keep returns true (blocks whose upload resumes) stay.
func CleanupWorkDirs(dir string, keep func(name string) bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, e := range entries {
		name := e.Name()
		_, ulidErr := ulid.Parse(name)
		if ulidErr == nil && keep != nil && keep(name) {
			continue
		}
		if e.IsDir() && (strings.HasSuffix(name, ".work") || ulidErr == nil) {
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}
