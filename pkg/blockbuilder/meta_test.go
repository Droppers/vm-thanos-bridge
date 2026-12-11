package blockbuilder

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/objstore"

	"github.com/Droppers/vm-thanos-bridge/pkg/vm"
)

func buildSmallBlock(t *testing.T, dir string) *Stats {
	t.Helper()
	mint := int64(1_700_000_000_000) - int64(1_700_000_000_000)%7_200_000
	maxt := mint + 7_200_000
	st, err := Build(context.Background(), slog.New(slog.DiscardHandler), Options{Dir: dir, ExternalLabels: labels.FromStrings("replica", "a")}, mint, maxt,
		func(_ context.Context, fn func(*vm.Series) error) error {
			for i := 0; i < 50; i++ {
				s := &vm.Series{Labels: labels.FromStrings("__name__", "m", "i", strconv.Itoa(i))}
				for ts := mint; ts < maxt; ts += 30_000 {
					s.Timestamps = append(s.Timestamps, ts)
					s.Values = append(s.Values, float64(ts%97+int64(i)))
				}
				if err := fn(s); err != nil {
					return err
				}
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// recordingBucket records uploads and can fail Attributes calls.
type recordingBucket struct {
	objstore.Bucket
	mu            sync.Mutex
	uploads       []string
	attributesErr error
}

func (b *recordingBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.mu.Lock()
	b.uploads = append(b.uploads, name)
	b.mu.Unlock()
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func (b *recordingBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if b.attributesErr != nil {
		return objstore.ObjectAttributes{}, b.attributesErr
	}
	return b.Bucket.Attributes(ctx, name)
}

func TestUploadResumesInterruptedUpload(t *testing.T) {
	ctx := context.Background()
	st := buildSmallBlock(t, t.TempDir())
	id := st.ULID.String()
	chunk, err := os.ReadFile(filepath.Join(st.Dir, ChunksDirname, "000001"))
	if err != nil {
		t.Fatal(err)
	}
	index, err := os.ReadFile(filepath.Join(st.Dir, IndexFilename))
	if err != nil {
		t.Fatal(err)
	}
	// An earlier attempt stored the chunk file and part of the index.
	inner := objstore.NewInMemBucket()
	_ = inner.Upload(ctx, id+"/chunks/000001", bytes.NewReader(chunk))
	_ = inner.Upload(ctx, id+"/index", bytes.NewReader(index[:len(index)/2]))

	bkt := &recordingBucket{Bucket: inner}
	skipped, err := Upload(ctx, slog.New(slog.DiscardHandler), bkt, st.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if skipped != int64(len(chunk)) {
		t.Fatalf("skipped %d bytes, want the chunk file (%d)", skipped, len(chunk))
	}
	want := []string{id + "/index", id + "/meta.json"}
	if len(bkt.uploads) != len(want) || bkt.uploads[0] != want[0] || bkt.uploads[1] != want[1] {
		t.Fatalf("uploads %v, want %v (the incomplete index again, meta.json last)", bkt.uploads, want)
	}
	stored := inner.Objects()[id+"/index"]
	if !bytes.Equal(stored, index) {
		t.Fatal("the incomplete index must be replaced by the whole file")
	}

	// A fresh upload stores everything, meta.json last.
	st2 := buildSmallBlock(t, t.TempDir())
	bkt2 := &recordingBucket{Bucket: objstore.NewInMemBucket()}
	if skipped, err := Upload(ctx, slog.New(slog.DiscardHandler), bkt2, st2.Dir); err != nil || skipped != 0 {
		t.Fatalf("fresh upload: skipped %d, %v", skipped, err)
	}
	if n := len(bkt2.uploads); n < 3 || bkt2.uploads[n-1] != path.Join(st2.ULID.String(), MetaFilename) {
		t.Fatalf("uploads %v: meta.json must come last", bkt2.uploads)
	}
}

func TestUploadStopsWhenTheBucketCannotBeChecked(t *testing.T) {
	st := buildSmallBlock(t, t.TempDir())
	inner := objstore.NewInMemBucket()
	bkt := &recordingBucket{Bucket: inner, attributesErr: errors.New("bucket unreachable")}
	if _, err := Upload(context.Background(), slog.New(slog.DiscardHandler), bkt, st.Dir); err == nil {
		t.Fatal("expected an error")
	}
	if ok, _ := inner.Exists(context.Background(), path.Join(st.ULID.String(), MetaFilename)); ok {
		t.Fatal("meta.json must not be uploaded after an error")
	}
}

func TestLoadBlock(t *testing.T) {
	dir := t.TempDir()
	st := buildSmallBlock(t, dir)
	got, m, err := LoadBlock(st.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.ULID != st.ULID || got.Series != st.Series || got.Samples != st.Samples || got.Chunks != st.Chunks ||
		got.MinTime != st.MinTime || got.MaxTime != st.MaxTime || m.Thanos.Labels["replica"] != "a" {
		t.Fatalf("got %+v, want %+v", got, st)
	}

	// Under another block's name.
	other := filepath.Join(dir, ulid.MustNew(ulid.Now(), rand.Reader).String())
	if err := os.Rename(st.Dir, other); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadBlock(other); err == nil {
		t.Fatal("a block dir whose name doesn't match meta.json must be rejected")
	}
	if err := os.Rename(other, st.Dir); err != nil {
		t.Fatal(err)
	}
	// A file shorter than recorded.
	if err := os.Truncate(filepath.Join(st.Dir, IndexFilename), 5); err != nil {
		t.Fatal(err)
	}
	if _, _, err := LoadBlock(st.Dir); err == nil {
		t.Fatal("a truncated index must be rejected")
	}
	if _, _, err := LoadBlock(filepath.Join(dir, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing block: %v", err)
	}
}

func TestCleanupWorkDirsKeepsResumableBlocks(t *testing.T) {
	dir := t.TempDir()
	kept := ulid.MustNew(ulid.Now(), rand.Reader).String()
	stale := ulid.MustNew(ulid.Now(), rand.Reader).String()
	for _, name := range []string{kept, stale, stale + ".work", "state-file-dir"} {
		if err := os.MkdirAll(filepath.Join(dir, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := CleanupWorkDirs(dir, func(name string) bool { return name == kept }); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{kept: true, stale: false, stale + ".work": false, "state-file-dir": true} {
		_, err := os.Stat(filepath.Join(dir, name))
		if exists := err == nil; exists != want {
			t.Errorf("%s: exists=%v, want %v", name, exists, want)
		}
	}
}
