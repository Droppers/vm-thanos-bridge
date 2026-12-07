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
	"os"
	"path"
	"path/filepath"
	"sort"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/thanos-io/objstore"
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
	NumSamples      uint64 `json:"numSamples,omitempty"`
	NumFloatSamples uint64 `json:"numFloatSamples,omitempty"`
	NumSeries       uint64 `json:"numSeries,omitempty"`
	NumChunks       uint64 `json:"numChunks,omitempty"`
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

// Upload uploads a block directory to the bucket: chunks, index, then meta.json.
func Upload(ctx context.Context, logger log.Logger, bkt objstore.Bucket, dir string) error {
	id, err := ulid.Parse(filepath.Base(dir))
	if err != nil {
		return fmt.Errorf("not a block dir: %w", err)
	}
	metaBytes, err := os.ReadFile(filepath.Join(dir, MetaFilename))
	if err != nil {
		return err
	}
	m, err := ReadMeta(bytes.NewReader(metaBytes))
	if err != nil {
		return err
	}
	if len(m.Thanos.Labels) == 0 {
		return errors.New("refusing to upload a block without external labels")
	}
	if err := objstore.UploadDir(ctx, logger, bkt, filepath.Join(dir, ChunksDirname), path.Join(id.String(), ChunksDirname)); err != nil {
		return fmt.Errorf("upload chunks: %w", err)
	}
	if err := objstore.UploadFile(ctx, logger, bkt, filepath.Join(dir, IndexFilename), path.Join(id.String(), IndexFilename)); err != nil {
		return fmt.Errorf("upload index: %w", err)
	}
	if err := bkt.Upload(ctx, path.Join(id.String(), MetaFilename), bytes.NewReader(metaBytes)); err != nil {
		return fmt.Errorf("upload meta.json: %w", err)
	}
	return nil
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
