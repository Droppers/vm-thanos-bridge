// Package extsort sorts (labels, XOR chunks) records by label set with bounded
// memory: records are buffered up to a byte budget, then sorted and spilled to
// run files, and finally k-way merged. Records with identical labels (series
// that arrived in several fragments) are merged into one, with their samples
// re-encoded into full chunks.
//
// Used by the block builder (whole 2h windows) and by the StoreAPI (query
// results must be streamed sorted by labels).
//
// Duplicate timestamps use xorchunk.Resolve, independently of record order.
// At most MaxFanIn runs are merged at once (more runs are merged in
// intermediate passes), which bounds open files and read buffers. Memory per
// series is not bounded: all fragments of one series are merged in memory.
package extsort

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// Record is one series with its encoded chunks.
type Record struct {
	Labels labels.Labels
	Chunks []xorchunk.Chunk
	seq    uint64 // insertion order, tie-breaker for equal labels
}

// MaxFanIn is the maximum number of runs merged at once.
var MaxFanIn = 128

// Sorter buffers records and spills sorted runs to dir when the buffer exceeds limit bytes.
type Sorter struct {
	ctx     context.Context
	dir     string
	limit   int
	symbols bool

	recs   []Record
	size   int
	syms   map[string]struct{}
	runs   int // run files currently on disk
	spills int // runs ever spilled (stats)
	seq    uint64

	// ChunkWindow (ms): merged series are re-encoded per epoch-aligned window of
	// this size (see xorchunk.EncodeWindows). 0 = no windows.
	ChunkWindow int64

	// Stats
	Records   int
	Fragments int // records merged into an earlier record with the same labels
}

// New creates a sorter. Run files go to dir, which is created on first spill
// and removed by Close. If collectSymbols is set, the sorted, de-duplicated
// label names and values are available via Symbols (needed for TSDB indexes).
func New(dir string, limit int, collectSymbols bool) *Sorter {
	return NewWithContext(context.Background(), dir, limit, collectSymbols)
}

// NewWithContext creates a sorter whose work stops when ctx is canceled.
// The caller must still Close the sorter to remove its temporary files.
func NewWithContext(ctx context.Context, dir string, limit int, collectSymbols bool) *Sorter {
	if limit <= 0 {
		limit = 64 << 20
	}
	s := &Sorter{ctx: ctx, dir: dir, limit: limit, symbols: collectSymbols}
	if collectSymbols {
		s.syms = map[string]struct{}{}
	}
	return s
}

// Runs returns the number of runs spilled so far.
func (s *Sorter) Runs() int { return s.spills }

// Close removes the run files.
func (s *Sorter) Close() error { return os.RemoveAll(s.dir) }

// Add buffers a record (the sorter keeps references to its labels and chunk data).
func (s *Sorter) Add(r Record) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	sz := 64
	r.Labels.Range(func(l labels.Label) {
		sz += len(l.Name) + len(l.Value) + 32
		if s.symbols {
			s.syms[l.Name] = struct{}{}
			s.syms[l.Value] = struct{}{}
		}
	})
	for _, c := range r.Chunks {
		sz += len(c.Data) + 48
	}
	r.seq = s.seq
	s.seq++
	s.recs = append(s.recs, r)
	s.size += sz
	s.Records++
	if s.size >= s.limit {
		return s.spill()
	}
	return nil
}

func (s *Sorter) sortBuffer() {
	slices.SortStableFunc(s.recs, func(a, b Record) int { return labels.Compare(a.Labels, b.Labels) })
}

func (s *Sorter) sortedSymbols() []string {
	out := make([]string, 0, len(s.syms))
	for k := range s.syms {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (s *Sorter) spill() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if len(s.recs) == 0 {
		return nil
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	s.sortBuffer()
	if err := writeFile(runPath(s.dir, s.runs), func(w *bufio.Writer) error {
		var buf []byte
		for _, r := range s.recs {
			if err := s.ctx.Err(); err != nil {
				return err
			}
			buf = encodeRecord(buf[:0], r)
			if _, err := w.Write(buf); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("write run: %w", err)
	}
	if s.symbols {
		syms := s.sortedSymbols()
		if err := writeFile(symPath(s.dir, s.runs), func(w *bufio.Writer) error {
			var tmp [binary.MaxVarintLen64]byte
			for _, sym := range syms {
				if err := s.ctx.Err(); err != nil {
					return err
				}
				n := binary.PutUvarint(tmp[:], uint64(len(sym)))
				if _, err := w.Write(tmp[:n]); err != nil {
					return err
				}
				if _, err := w.WriteString(sym); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("write symbols: %w", err)
		}
		s.syms = map[string]struct{}{}
	}
	s.runs++
	s.spills++
	clear(s.recs)
	s.recs = s.recs[:0]
	s.size = 0
	return nil
}

// finish prepares iteration: if anything was spilled, the rest is spilled too
// (so everything is merged from runs); otherwise the buffer is sorted in memory.
func (s *Sorter) finish() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.runs > 0 {
		if err := s.spill(); err != nil {
			return err
		}
		return s.reduceRuns()
	}
	s.sortBuffer()
	return s.ctx.Err()
}

func tmpRunPath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("merged-run-%05d", i))
}
func tmpSymPath(dir string, i int) string {
	return filepath.Join(dir, fmt.Sprintf("merged-sym-%05d", i))
}

// reduceRuns merges runs in groups of MaxFanIn until at most MaxFanIn are left.
// Records keep their sequence numbers; equal labels are merged by Iterate.
func (s *Sorter) reduceRuns() error {
	fanIn := max(MaxFanIn, 2)
	for s.runs > fanIn {
		groups := (s.runs + fanIn - 1) / fanIn
		for g := 0; g < groups; g++ {
			if err := s.ctx.Err(); err != nil {
				return err
			}
			lo, hi := g*fanIn, min((g+1)*fanIn, s.runs)
			if err := s.mergeRuns(lo, hi, tmpRunPath(s.dir, g)); err != nil {
				return fmt.Errorf("merge runs: %w", err)
			}
			if s.symbols {
				if err := s.mergeSyms(lo, hi, tmpSymPath(s.dir, g)); err != nil {
					return fmt.Errorf("merge symbols: %w", err)
				}
			}
		}
		if err := s.ctx.Err(); err != nil {
			return err
		}
		for i := 0; i < s.runs; i++ {
			_ = os.Remove(runPath(s.dir, i))
			_ = os.Remove(symPath(s.dir, i))
		}
		for g := 0; g < groups; g++ {
			if err := os.Rename(tmpRunPath(s.dir, g), runPath(s.dir, g)); err != nil {
				return err
			}
			if s.symbols {
				if err := os.Rename(tmpSymPath(s.dir, g), symPath(s.dir, g)); err != nil {
					return err
				}
			}
		}
		s.runs = groups
	}
	return nil
}

// openRuns opens runs [lo, hi) as a heap ordered by (labels, insertion order).
func (s *Sorter) openRuns(lo, hi int) (*runHeap, func(), error) {
	h := &runHeap{}
	var files []*os.File
	closeAll := func() {
		for _, f := range files {
			f.Close()
		}
	}
	for i := lo; i < hi; i++ {
		if err := s.ctx.Err(); err != nil {
			closeAll()
			return nil, nil, err
		}
		rr, err := openRun(runPath(s.dir, i), readBufferSize(hi-lo))
		if rr != nil && rr.f != nil {
			files = append(files, rr.f)
		}
		if err != nil {
			closeAll()
			return nil, nil, err
		}
		if !rr.done {
			*h = append(*h, rr)
		}
	}
	heap.Init(h)
	return h, closeAll, nil
}

func (s *Sorter) mergeRuns(lo, hi int, out string) error {
	h, closeAll, err := s.openRuns(lo, hi)
	if err != nil {
		return err
	}
	defer closeAll()
	return writeFile(out, func(w *bufio.Writer) error {
		var buf []byte
		for h.Len() > 0 {
			if err := s.ctx.Err(); err != nil {
				return err
			}
			top := (*h)[0]
			buf = encodeRecord(buf[:0], top.cur) // before next(): labels point into the reader's scratch
			if _, err := w.Write(buf); err != nil {
				return err
			}
			if err := top.next(); err != nil {
				return err
			}
			if top.done {
				heap.Pop(h)
			} else {
				heap.Fix(h, 0)
			}
		}
		return nil
	})
}

func (s *Sorter) mergeSyms(lo, hi int, out string) error {
	return writeFile(out, func(w *bufio.Writer) error {
		var tmp [binary.MaxVarintLen64]byte
		return s.iterateSymbols(lo, hi, func(sym string) error {
			n := binary.PutUvarint(tmp[:], uint64(len(sym)))
			if _, err := w.Write(tmp[:n]); err != nil {
				return err
			}
			_, err := w.WriteString(sym)
			return err
		})
	})
}

func (s *Sorter) iterateSymbols(lo, hi int, fn func(string) error) error {
	h := &symHeap{}
	for i := lo; i < hi; i++ {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		f, err := os.Open(symPath(s.dir, i))
		if err != nil {
			return err
		}
		defer f.Close()
		sr := &symReader{r: bufio.NewReaderSize(f, 32<<10)}
		if err := sr.next(); err != nil {
			return err
		}
		if !sr.done {
			*h = append(*h, sr)
		}
	}
	heap.Init(h)
	var last string
	first := true
	for h.Len() > 0 {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		top := (*h)[0]
		if first || top.cur != last {
			if err := fn(top.cur); err != nil {
				return err
			}
			last, first = top.cur, false
		}
		if err := top.next(); err != nil {
			return err
		}
		if top.done {
			heap.Pop(h)
		} else {
			heap.Fix(h, 0)
		}
	}
	return nil
}

// Symbols calls fn for every distinct label name/value in sorted order.
// Must be called before Iterate. Requires collectSymbols.
func (s *Sorter) Symbols(fn func(string) error) error {
	if !s.symbols {
		return fmt.Errorf("symbols were not collected")
	}
	if err := s.finish(); err != nil {
		return err
	}
	if s.runs == 0 {
		for _, sym := range s.sortedSymbols() {
			if err := s.ctx.Err(); err != nil {
				return err
			}
			if err := fn(sym); err != nil {
				return err
			}
		}
		return nil
	}
	return s.iterateSymbols(0, s.runs, fn)
}

// Iterate calls fn for every distinct series in label order, merging records
// with equal labels. Can be called once.
func (s *Sorter) Iterate(fn func(Record) error) error {
	if err := s.finish(); err != nil {
		return err
	}
	var next func() (Record, bool, error)
	if s.runs == 0 {
		i := 0
		next = func() (Record, bool, error) {
			if i >= len(s.recs) {
				return Record{}, false, nil
			}
			r := s.recs[i]
			s.recs[i] = Record{} // release for GC as we go
			i++
			return r, true, nil
		}
	} else {
		h, closeAll, err := s.openRuns(0, s.runs)
		if err != nil {
			return err
		}
		defer closeAll()
		next = func() (Record, bool, error) {
			if h.Len() == 0 {
				return Record{}, false, nil
			}
			top := (*h)[0]
			r := top.cur
			if err := top.next(); err != nil {
				return r, false, err
			}
			if top.done {
				heap.Pop(h)
			} else {
				heap.Fix(h, 0)
			}
			return r, true, nil
		}
	}

	cur, ok, err := next()
	if err != nil || !ok {
		return err
	}
	fragmented := false
	for {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		nxt, ok, err := next()
		if err != nil {
			return err
		}
		if ok && labels.Equal(nxt.Labels, cur.Labels) {
			// Collect all fragments first, merge once (re-encoding per fragment is quadratic).
			cur.Chunks = append(cur.Chunks, nxt.Chunks...)
			s.Fragments++
			fragmented = true
			continue
		}
		if fragmented {
			if cur.Chunks, err = MergeChunksWindow(cur.Chunks, s.ChunkWindow); err != nil {
				return err
			}
			fragmented = false
		}
		if err := fn(cur); err != nil {
			return err
		}
		if !ok {
			return nil
		}
		cur = nxt
	}
}

// MergeChunks decodes, sorts, de-duplicates and re-encodes the samples of a
// series that arrived in several fragments.
func MergeChunks(chks []xorchunk.Chunk) ([]xorchunk.Chunk, error) {
	return MergeChunksWindow(chks, 0)
}

// MergeChunksWindow is MergeChunks with chunks cut per window of windowMs.
// Only XOR chunks can be merged: native histogram series are built whole, so
// a fragment of one means two records claimed the same labels.
func MergeChunksWindow(chks []xorchunk.Chunk, windowMs int64) ([]xorchunk.Chunk, error) {
	var ts []int64
	var vs []float64
	for _, c := range chks {
		if c.Encoding() != chunkenc.EncXOR {
			return nil, fmt.Errorf("cannot merge fragments of a series with %s chunks", c.Encoding())
		}
	}
	for _, c := range chks {
		var err error
		if ts, vs, err = xorchunk.Decode(c.Data, ts, vs); err != nil {
			return nil, err
		}
	}
	ts, vs = SortSamples(ts, vs)
	return xorchunk.EncodeWindows(nil, ts, vs, xorchunk.MaxSamplesPerChunk, windowMs), nil
}

// SortSamples sorts samples by timestamp and resolves samples with the same
// timestamp with xorchunk.Resolve (independent of their order). It reuses ts
// and vs.
func SortSamples(ts []int64, vs []float64) ([]int64, []float64) {
	type sample struct {
		t int64
		v float64
	}
	ss := make([]sample, len(ts))
	for i := range ss {
		ss[i] = sample{ts[i], vs[i]}
	}
	slices.SortStableFunc(ss, func(a, b sample) int {
		switch {
		case a.t < b.t:
			return -1
		case a.t > b.t:
			return 1
		}
		return 0
	})
	ts, vs = ts[:0], vs[:0]
	for _, x := range ss {
		if n := len(ts); n > 0 && ts[n-1] == x.t {
			vs[n-1] = xorchunk.Resolve(vs[n-1], x.v)
			continue
		}
		ts = append(ts, x.t)
		vs = append(vs, x.v)
	}
	return ts, vs
}

// SortedUnique reports whether ts is strictly increasing.
func SortedUnique(ts []int64) bool {
	for i := 1; i < len(ts); i++ {
		if ts[i] <= ts[i-1] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------

func runPath(dir string, i int) string { return filepath.Join(dir, fmt.Sprintf("run-%05d", i)) }
func symPath(dir string, i int) string { return filepath.Join(dir, fmt.Sprintf("sym-%05d", i)) }

func writeFile(path string, fn func(*bufio.Writer) error) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	if err := fn(w); err != nil {
		_ = f.Close()
		return err
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// Record layout:
//
//	uvarint seq
//	uvarint numLabels, then per label: uvarint len, name, uvarint len, value
//	uvarint numChunks, then per chunk: varint mint, uvarint (maxt-mint), byte encoding, uvarint len, data
func encodeRecord(buf []byte, r Record) []byte {
	buf = binary.AppendUvarint(buf, r.seq)
	buf = binary.AppendUvarint(buf, uint64(r.Labels.Len()))
	r.Labels.Range(func(l labels.Label) {
		buf = binary.AppendUvarint(buf, uint64(len(l.Name)))
		buf = append(buf, l.Name...)
		buf = binary.AppendUvarint(buf, uint64(len(l.Value)))
		buf = append(buf, l.Value...)
	})
	buf = binary.AppendUvarint(buf, uint64(len(r.Chunks)))
	for _, c := range r.Chunks {
		buf = binary.AppendVarint(buf, c.MinTime)
		buf = binary.AppendUvarint(buf, uint64(c.MaxTime-c.MinTime))
		buf = append(buf, byte(c.Enc))
		buf = binary.AppendUvarint(buf, uint64(len(c.Data)))
		buf = append(buf, c.Data...)
	}
	return buf
}

type runReader struct {
	f       *os.File
	r       *bufio.Reader
	cur     Record
	done    bool
	sb      labels.ScratchBuilder
	scratch []byte
}

// readBufferSize keeps the merge's read buffers at ~16 MiB in total (32-256 KiB each).
func readBufferSize(runs int) int {
	return min(256<<10, max(32<<10, (16<<20)/max(runs, 1)))
}

func openRun(path string, bufSize int) (*runReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	rr := &runReader{f: f, r: bufio.NewReaderSize(f, bufSize), sb: labels.NewScratchBuilder(32)}
	rr.sb.SetUnsafeAdd(true) // label bytes point into rr.scratch, which is reused
	return rr, rr.next()
}

func (rr *runReader) next() error {
	seq, err := binary.ReadUvarint(rr.r)
	if err == io.EOF {
		rr.done = true
		return nil
	}
	if err != nil {
		return err
	}
	n, err := binary.ReadUvarint(rr.r)
	if err != nil {
		return err
	}
	type span struct{ no, nl, vo, vl int }
	spans := make([]span, n)
	rr.scratch = rr.scratch[:0]
	for i := range spans {
		nl, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return err
		}
		spans[i].no, spans[i].nl = len(rr.scratch), int(nl)
		if rr.scratch, err = readN(rr.r, rr.scratch, int(nl)); err != nil {
			return err
		}
		vl, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return err
		}
		spans[i].vo, spans[i].vl = len(rr.scratch), int(vl)
		if rr.scratch, err = readN(rr.r, rr.scratch, int(vl)); err != nil {
			return err
		}
	}
	rr.sb.Reset()
	for _, sp := range spans {
		rr.sb.Add(yolo(rr.scratch[sp.no:sp.no+sp.nl]), yolo(rr.scratch[sp.vo:sp.vo+sp.vl]))
	}
	lset := rr.sb.Labels()

	nc, err := binary.ReadUvarint(rr.r)
	if err != nil {
		return err
	}
	chks := make([]xorchunk.Chunk, nc)
	for i := range chks {
		mint, err := binary.ReadVarint(rr.r)
		if err != nil {
			return err
		}
		d, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return err
		}
		enc, err := rr.r.ReadByte()
		if err != nil {
			return err
		}
		l, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return err
		}
		data := make([]byte, l)
		if _, err := io.ReadFull(rr.r, data); err != nil {
			return err
		}
		chks[i] = xorchunk.Chunk{MinTime: mint, MaxTime: mint + int64(d), Data: data, Enc: chunkenc.Encoding(enc)}
	}
	rr.cur = Record{Labels: lset, Chunks: chks, seq: seq}
	return nil
}

func readN(r *bufio.Reader, dst []byte, n int) ([]byte, error) {
	off := len(dst)
	dst = slices.Grow(dst, n)[:off+n]
	_, err := io.ReadFull(r, dst[off:])
	return dst, err
}

func yolo(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

type runHeap []*runReader

func (h runHeap) Len() int { return len(h) }
func (h runHeap) Less(i, j int) bool {
	if c := labels.Compare(h[i].cur.Labels, h[j].cur.Labels); c != 0 {
		return c < 0
	}
	return h[i].cur.seq < h[j].cur.seq
}
func (h runHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *runHeap) Push(x any)   { *h = append(*h, x.(*runReader)) }
func (h *runHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type symReader struct {
	r    *bufio.Reader
	cur  string
	done bool
}

func (s *symReader) next() error {
	n, err := binary.ReadUvarint(s.r)
	if err == io.EOF {
		s.done = true
		return nil
	}
	if err != nil {
		return err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(s.r, b); err != nil {
		return err
	}
	s.cur = string(b)
	return nil
}

type symHeap []*symReader

func (h symHeap) Len() int           { return len(h) }
func (h symHeap) Less(i, j int) bool { return h[i].cur < h[j].cur }
func (h symHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *symHeap) Push(x any)        { *h = append(*h, x.(*symReader)) }
func (h *symHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
