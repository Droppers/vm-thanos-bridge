package blockbuilder

// Block metadata and upload without importing Thanos' Go packages. Only the
// documented on-disk/bucket formats are relied on:
//   - Prometheus TSDB block meta.json (version 1)
//   - Thanos' "thanos" section in meta.json (version 1)
//   - bucket layout <ULID>/{chunks/*, index, meta.json}, meta.json uploaded last
//     (a block without meta.json is treated as a partial upload by Thanos).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"

	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"

	"github.com/Droppers/vm-thanos-bridge/internal/logging"
)

const (
	ChunksDirname = "chunks"
	IndexFilename = "index"
	MetaFilename  = "meta.json"
	// DeletionMarkFilename marks a block the compactor is about to delete
	// (Thanos' deletion-mark.json).
	DeletionMarkFilename = "deletion-mark.json"
)

// Meta is a TSDB block meta.json with the Thanos section.
type Meta struct {
	ULID       ulid.ULID      `json:"ulid"`
	MinTime    int64          `json:"minTime"`
	MaxTime    int64          `json:"maxTime"`
	Stats      MetaStats      `json:"stats,omitempty"`
	Compaction MetaCompaction `json:"compaction"`
	Version    int            `json:"version"`
	Thanos     ThanosMeta     `json:"thanos"`
}

type MetaStats struct {
	NumSamples          uint64 `json:"numSamples,omitempty"`
	NumFloatSamples     uint64 `json:"numFloatSamples,omitempty"`
	NumHistogramSamples uint64 `json:"numHistogramSamples,omitempty"`
	NumSeries           uint64 `json:"numSeries,omitempty"`
	NumChunks           uint64 `json:"numChunks,omitempty"`
}

type MetaCompaction struct {
	Level   int         `json:"level"`
	Sources []ulid.ULID `json:"sources,omitempty"`
}

type ThanosMeta struct {
	Version    int               `json:"version"`
	Labels     map[string]string `json:"labels"`
	Downsample struct {
		Resolution int64 `json:"resolution"`
	} `json:"downsample"`
	Source       string     `json:"source"`
	SegmentFiles []string   `json:"segment_files,omitempty"`
	Files        []MetaFile `json:"files,omitempty"`
}

type MetaFile struct {
	RelPath   string `json:"rel_path"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

// ReadMeta parses meta.json and checks the versions this code understands.
func ReadMeta(r io.Reader) (*Meta, error) {
	var m Meta
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return nil, fmt.Errorf("decode meta.json: %w", err)
	}
	if m.Version != 1 {
		return nil, fmt.Errorf("unexpected meta.json version %d", m.Version)
	}
	if m.Thanos.Version > 1 {
		return nil, fmt.Errorf("unexpected thanos meta version %d", m.Thanos.Version)
	}
	return &m, nil
}

// writeMeta writes meta.json into dir, including file stats of the block.
func writeMeta(dir string, m *Meta) error {
	entries, err := os.ReadDir(filepath.Join(dir, ChunksDirname))
	if err != nil {
		return err
	}
	m.Thanos.SegmentFiles = m.Thanos.SegmentFiles[:0]
	m.Thanos.Files = m.Thanos.Files[:0]
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			return err
		}
		m.Thanos.SegmentFiles = append(m.Thanos.SegmentFiles, e.Name())
		m.Thanos.Files = append(m.Thanos.Files, MetaFile{RelPath: path.Join(ChunksDirname, e.Name()), SizeBytes: info.Size()})
	}
	info, err := os.Stat(filepath.Join(dir, IndexFilename))
	if err != nil {
		return err
	}
	m.Thanos.Files = append(m.Thanos.Files, MetaFile{RelPath: IndexFilename, SizeBytes: info.Size()}, MetaFile{RelPath: MetaFilename})
	sort.Strings(m.Thanos.SegmentFiles)

	b, err := json.MarshalIndent(m, "", "\t")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, MetaFilename+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, MetaFilename))
}

// Upload uploads a block directory to the bucket: chunks, index, then
// meta.json. It returns the bytes it did not upload again.
//
// An upload resumes where an interrupted attempt of the same block stopped:
// chunk and index files already in the bucket with their full size are
// skipped. That is safe because a block's ULID is only ever used for this one
// local block (a rebuild gets a new ULID), and an object only has its full
// size once all of it was written (object stores commit uploads as a whole; an
// interrupted write to the filesystem provider leaves a shorter file), so an
// object of the right size under this ULID holds these bytes. meta.json, which
// makes the block visible to Thanos, is always uploaded, and last.
func Upload(ctx context.Context, logger *slog.Logger, bkt objstore.Bucket, dir string) (skippedBytes int64, err error) {
	id, err := ulid.Parse(filepath.Base(dir))
	if err != nil {
		return 0, fmt.Errorf("not a block dir: %w", err)
	}
	metaBytes, err := os.ReadFile(filepath.Join(dir, MetaFilename))
	if err != nil {
		return 0, err
	}
	m, err := ReadMeta(bytes.NewReader(metaBytes))
	if err != nil {
		return 0, err
	}
	if len(m.Thanos.Labels) == 0 {
		return 0, errors.New("refusing to upload a block without external labels")
	}
	chunks, err := os.ReadDir(filepath.Join(dir, ChunksDirname))
	if err != nil {
		return 0, err
	}
	var files []string // relative to dir, in upload order
	for _, e := range chunks {
		if !e.IsDir() {
			files = append(files, path.Join(ChunksDirname, e.Name()))
		}
	}
	files = append(files, IndexFilename)
	skippedFiles := 0
	for _, rel := range files {
		src, dst := filepath.Join(dir, filepath.FromSlash(rel)), path.Join(id.String(), rel)
		info, err := os.Stat(src)
		if err != nil {
			return skippedBytes, err
		}
		attrs, err := bkt.Attributes(ctx, dst)
		switch {
		case err == nil && attrs.Size == info.Size():
			skippedBytes += info.Size()
			skippedFiles++
			continue
		case err != nil && !bkt.IsObjNotFoundErr(err):
			return skippedBytes, fmt.Errorf("check %s: %w", dst, err)
		}
		if err := objstore.UploadFile(ctx, logging.GoKit(logger), bkt, src, dst); err != nil {
			return skippedBytes, fmt.Errorf("upload %s: %w", rel, err)
		}
	}
	if skippedFiles > 0 {
		logger.Info("resumed upload: files stored by an earlier attempt are not uploaded again",
			"ulid", id, "skipped_files", skippedFiles, "skipped_bytes", skippedBytes)
	}
	if err := bkt.Upload(ctx, path.Join(id.String(), MetaFilename), bytes.NewReader(metaBytes)); err != nil {
		return skippedBytes, fmt.Errorf("upload meta.json: %w", err)
	}
	return skippedBytes, nil
}

// LoadBlock opens a complete block directory written by Build (for example
// one kept across a restart): it reads meta.json and checks that every file
// it lists is present with its recorded size.
func LoadBlock(dir string) (*Stats, *Meta, error) {
	f, err := os.Open(filepath.Join(dir, MetaFilename))
	if err != nil {
		return nil, nil, err
	}
	m, err := ReadMeta(f)
	f.Close()
	if err != nil {
		return nil, nil, err
	}
	if m.ULID.String() != filepath.Base(dir) {
		return nil, nil, fmt.Errorf("meta.json is for block %s, not %s", m.ULID, filepath.Base(dir))
	}
	if len(m.Thanos.Files) == 0 {
		return nil, nil, errors.New("meta.json lists no files")
	}
	for _, mf := range m.Thanos.Files {
		if mf.RelPath == MetaFilename {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(mf.RelPath)))
		if err != nil {
			return nil, nil, err
		}
		if info.Size() != mf.SizeBytes {
			return nil, nil, fmt.Errorf("%s has %d bytes, meta.json says %d", mf.RelPath, info.Size(), mf.SizeBytes)
		}
	}
	return &Stats{
		ULID: m.ULID, Dir: dir, MinTime: m.MinTime, MaxTime: m.MaxTime,
		Series: m.Stats.NumSeries, Chunks: m.Stats.NumChunks, Samples: m.Stats.NumSamples,
	}, m, nil
}

// DeletePartial removes the objects of a block whose meta.json was never
// uploaded (best effort; Thanos' compactor also cleans up partial uploads).
func DeletePartial(ctx context.Context, bkt objstore.Bucket, id ulid.ULID) error {
	if ok, err := bkt.Exists(ctx, path.Join(id.String(), MetaFilename)); err != nil || ok {
		return err // never delete a complete block
	}
	return bkt.Iter(ctx, id.String()+"/", func(name string) error {
		return bkt.Delete(ctx, name)
	}, objstore.WithRecursiveIter())
}
