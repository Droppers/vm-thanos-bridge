package vm

// Reader for VictoriaMetrics' native export format (/api/v1/export/native).
//
// VictoriaMetrics streams its storage blocks as they are on disk (no
// decompression, no decoding, no text formatting), so the export is much
// cheaper for both sides than the JSON export. The format is not formally
// documented and VictoriaMetrics may change it between releases; every block is
// validated and any unexpected content fails the export (callers can fall back
// to JSON).
//
// The decoding below is ported from VictoriaMetrics (lib/encoding,
// lib/decimal, lib/storage; Apache License 2.0):
//
//	stream     = timeRange block*
//	timeRange  = int64(start) int64(end)                  8-byte big-endian zigzag each
//	block      = uint32(len) metricName uint32(len) portableBlock
//	metricName = tagValue(metricGroup) (tagValue(key) tagValue(value))*
//	             (vmselect leaves out the tenant, so it is the same in both versions)
//	tagValue   = bytes with 0x00/0x01/0x02 escaped as 0x00 '0'/'1'/'2', ended by 0x01
//	portableBlock = varint(minTs) varint(maxTs) varint(firstValue) uvarint(rows)
//	             varint(scale) byte(tsType) byte(valuesType) byte(precisionBits)
//	             bytes(timestampsData) bytes(valuesData)  bytes = uvarint(len) data
//
// Values are decimals: float = mantissa * 10^scale, with reserved mantissas for
// +Inf, -Inf and Prometheus' staleness marker.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

const (
	nativeContentType = "VictoriaMetrics/native"

	// Limits well above anything VictoriaMetrics produces (blocks hold at most
	// 8192 rows and 64KiB per column); text after the stream (an error message
	// VictoriaMetrics appends when an export fails midway) decodes as a length of
	// hundreds of MiB and is rejected by these.
	maxNativeMetricName = 1 << 20
	maxNativeBlock      = 4 << 20
	maxNativeRows       = 2 * 8192
	maxZSTDDecoded      = 8 << 20

	// VictoriaMetrics' marshal types (lib/encoding).
	mtZSTDNearestDelta2 = 1
	mtDeltaConst        = 2
	mtConst             = 3
	mtZSTDNearestDelta  = 4
	mtNearestDelta2     = 5
	mtNearestDelta      = 6

	// Reserved decimal mantissas (lib/decimal).
	decInfPos = 1<<63 - 1
	decInfNeg = -1 << 63
	decMax    = 1<<63 - 3
	decMin    = -1<<63 + 1
)

// ErrNativeFormat marks a native export that could not be decoded (an
// unsupported VictoriaMetrics version or something in between that is not
// VictoriaMetrics), as opposed to network errors. Use the JSON export instead.
var ErrNativeFormat = errors.New("unsupported native export")

func formatError(format string, args ...any) error {
	return fmt.Errorf("%w: %w", ErrNativeFormat, fmt.Errorf(format, args...))
}

// ExportNative is like ExportFragments (one call per storage block, so a series
// can arrive as several possibly overlapping fragments), using the native
// format. Samples outside [startMs, endMs] can be included: VictoriaMetrics
// exports whole blocks.
func (c *Client) ExportNative(ctx context.Context, selectors []string, startMs, endMs int64, fn func(*Series) error) error {
	form := url.Values{}
	for _, s := range selectors {
		form.Add("match[]", s)
	}
	form.Set("start", FormatTime(startMs))
	form.Set("end", FormatTime(endMs))
	resp, err := c.post(ctx, "/api/v1/export/native", form)
	if se := (*StatusError)(nil); errors.As(err, &se) && se.Code == http.StatusNotFound {
		return fmt.Errorf("%w: %w", ErrNativeFormat, err) // e.g. a proxy that only allows some paths
	}
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if complete {
			_, _ = io.Copy(io.Discard, resp.Body)
		}
		_ = resp.Body.Close()
	}()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, nativeContentType) {
		return formatError("/api/v1/export/native: unexpected content type %q", ct)
	}
	d, err := getNativeDecoder()
	if err != nil {
		return err
	}
	defer putNativeDecoder(d)
	r := getExportReader(resp.Body)
	defer putExportReader(r)
	if err := d.decodeStream(ctx, r, fn); err != nil {
		return fmt.Errorf("/api/v1/export/native: %w", err)
	}
	complete = true
	return nil
}

type nativeDecoder struct {
	zd *zstd.Decoder
	sb labels.ScratchBuilder

	mn, prevMn, blk []byte
	tag             []byte
	spans           []int
	zbuf            []byte
	ints            []int64
	lbls            labels.Labels
	s               Series
}

func newNativeDecoder() (*nativeDecoder, error) {
	zd, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxZSTDDecoded))
	if err != nil {
		return nil, err
	}
	return &nativeDecoder{zd: zd, sb: newScratch()}, nil
}

func (d *nativeDecoder) close() { d.zd.Close() }

// nativeDecoders holds the decoders of finished exports, with their zstd
// decoder and buffers. A zstd decoder without a stream starts no goroutines,
// so one that the pool drops needs no Close.
var nativeDecoders sync.Pool

// maxPooledBuffer: buffers that grew beyond this (rare, very large blocks) are
// not kept in the pool.
const maxPooledBuffer = 1 << 20

func getNativeDecoder() (*nativeDecoder, error) {
	if d, ok := nativeDecoders.Get().(*nativeDecoder); ok {
		return d, nil
	}
	return newNativeDecoder()
}

func putNativeDecoder(d *nativeDecoder) {
	// Forget the last series: its labels belong to the previous caller, and
	// the next stream must not match its metric name.
	d.lbls = labels.EmptyLabels()
	d.prevMn = d.prevMn[:0]
	d.s = Series{Timestamps: d.s.Timestamps[:0], Values: d.s.Values[:0]}
	for _, b := range []*[]byte{&d.mn, &d.prevMn, &d.blk, &d.tag, &d.zbuf} {
		if cap(*b) > maxPooledBuffer {
			*b = nil
		}
	}
	if cap(d.ints) > maxPooledBuffer/8 {
		d.ints = nil
	}
	if cap(d.s.Timestamps) > maxPooledBuffer/8 {
		d.s.Timestamps, d.s.Values = nil, nil
	}
	nativeDecoders.Put(d)
}

func (d *nativeDecoder) decodeStream(ctx context.Context, r io.Reader, fn func(*Series) error) error {
	var hdr [16]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.EOF {
			return formatError("empty response")
		}
		return fmt.Errorf("read time range: %w", err)
	}
	if start, end := unzigzag(binary.BigEndian.Uint64(hdr[:8])), unzigzag(binary.BigEndian.Uint64(hdr[8:])); end < start {
		return formatError("bad time range %d..%d", start, end)
	}
	for n := 0; ; n++ {
		var err error
		if d.mn, err = readChunk(r, d.mn[:0], maxNativeMetricName); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("block %d: metric name: %w", n, err)
		}
		if d.blk, err = readChunk(r, d.blk[:0], maxNativeBlock); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return fmt.Errorf("block %d: %w", n, err)
		}
		if err := d.decodeBlock(); err != nil {
			return formatError("block %d: %w", n, err)
		}
		if len(d.s.Timestamps) > 0 {
			if err := fn(&d.s); err != nil {
				return err
			}
		}
		if n%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// readChunk reads a uint32 length and that many bytes; io.EOF only if the
// stream ends before the length.
func readChunk(r io.Reader, dst []byte, limit int) ([]byte, error) {
	var lb [4]byte
	if _, err := io.ReadFull(r, lb[:]); err != nil {
		return dst, err
	}
	n := int(binary.BigEndian.Uint32(lb[:]))
	if n > limit {
		return dst, formatError("length %d exceeds %d", n, limit)
	}
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	if _, err := io.ReadFull(r, dst); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return dst, err
	}
	return dst, nil
}

func (d *nativeDecoder) decodeBlock() error {
	// Consecutive blocks of one series have the same metric name: reuse labels.
	if d.lbls.IsEmpty() || !bytes.Equal(d.mn, d.prevMn) {
		lbls, err := d.decodeMetricName(d.mn)
		if err != nil {
			return err
		}
		d.lbls = lbls
		d.prevMn = append(d.prevMn[:0], d.mn...)
	}
	d.s.Labels = d.lbls
	return d.decodeSamples(d.blk)
}

func (d *nativeDecoder) decodeMetricName(src []byte) (labels.Labels, error) {
	d.sb.Reset()
	var err error
	// Values are copied into one string by ScratchBuilder.Labels(); d.tag only
	// has to stay valid until then, so all of them go into one buffer.
	d.tag = d.tag[:0]
	spans := d.spans[:0] // start offsets in d.tag: name, then key, value, key, value...
	for len(src) > 0 {
		spans = append(spans, len(d.tag))
		if src, d.tag, err = unmarshalTagValue(d.tag, src); err != nil {
			return labels.EmptyLabels(), fmt.Errorf("metric name: %w", err)
		}
	}
	spans = append(spans, len(d.tag))
	d.spans = spans
	if len(spans) < 2 || len(spans)%2 != 0 {
		return labels.EmptyLabels(), fmt.Errorf("metric name: %d tag values", len(spans)-1)
	}
	part := func(i int) string { return yolo(d.tag[spans[i]:spans[i+1]]) }
	if name := part(0); name != "" {
		d.sb.Add(labels.MetricName, validUTF8(name))
	}
	for i := 1; i+1 < len(spans); i += 2 {
		if k, v := part(i), part(i+1); k != "" && v != "" {
			d.sb.Add(validUTF8(k), validUTF8(v))
		}
	}
	d.sb.Sort()
	return d.sb.Labels(), nil
}

// unmarshalTagValue appends the unescaped tag value at the start of src to dst.
func unmarshalTagValue(dst, src []byte) ([]byte, []byte, error) {
	n := bytes.IndexByte(src, 1)
	if n < 0 {
		return src, dst, errors.New("unterminated tag value")
	}
	b := src[:n]
	src = src[n+1:]
	for {
		n := bytes.IndexByte(b, 0)
		if n < 0 {
			return src, append(dst, b...), nil
		}
		dst = append(dst, b[:n]...)
		if n+1 >= len(b) {
			return src, dst, errors.New("missing escaped char")
		}
		switch b[n+1] {
		case '0', '1', '2':
			dst = append(dst, b[n+1]-'0')
		default:
			return src, dst, fmt.Errorf("unsupported escaped char %q", b[n+1])
		}
		b = b[n+2:]
	}
}

func (d *nativeDecoder) decodeSamples(src []byte) error {
	var (
		minTs, maxTs, firstValue, scale int64
		rows                            uint64
		ok                              = true
	)
	next := func() int64 {
		v, n := binary.Uvarint(src)
		if n <= 0 {
			ok = false
			return 0
		}
		src = src[n:]
		return unzigzag(v)
	}
	minTs, maxTs, firstValue = next(), next(), next()
	if ok {
		var n int
		if rows, n = binary.Uvarint(src); n <= 0 {
			ok = false
		} else {
			src = src[n:]
		}
	}
	scale = next()
	if !ok || len(src) < 3 {
		return errors.New("truncated block header")
	}
	tsType, valType, precisionBits := src[0], src[1], src[2]
	src = src[3:]
	switch {
	case rows == 0 || rows > maxNativeRows:
		return fmt.Errorf("bad row count %d", rows)
	case maxTs < minTs:
		return fmt.Errorf("max timestamp %d < min timestamp %d", maxTs, minTs)
	case scale < math.MinInt16 || scale > math.MaxInt16:
		return fmt.Errorf("bad scale %d", scale)
	case precisionBits < 1 || precisionBits > 64:
		return fmt.Errorf("bad precision bits %d", precisionBits)
	case tsType < 1 || tsType > 6 || valType < 1 || valType > 6:
		return fmt.Errorf("unsupported marshal types %d/%d", tsType, valType)
	}
	tsData, n := unmarshalBytes(src)
	if n <= 0 {
		return errors.New("truncated timestamps")
	}
	src = src[n:]
	valData, n := unmarshalBytes(src)
	if n <= 0 {
		return errors.New("truncated values")
	}
	if n != len(src) {
		return fmt.Errorf("%d unexpected bytes after the block", len(src)-n)
	}

	var err error
	s := &d.s
	if s.Timestamps, err = d.unmarshalInt64s(s.Timestamps[:0], tsData, tsType, minTs, int(rows)); err != nil {
		return fmt.Errorf("timestamps: %w", err)
	}
	if precisionBits < 64 {
		ensureNonDecreasing(s.Timestamps, minTs, maxTs) // lossy encoding (-precisionBits)
	} else if err := checkTimestamps(s.Timestamps, minTs, maxTs); err != nil {
		return err
	}
	if d.ints, err = d.unmarshalInt64s(d.ints[:0], valData, valType, firstValue, int(rows)); err != nil {
		return fmt.Errorf("values: %w", err)
	}
	s.Values = appendDecimalToFloat(s.Values[:0], d.ints, int16(scale))
	if !sortedUnique(s.Timestamps) {
		sortDedup(s)
	}
	return nil
}

func (d *nativeDecoder) unmarshalInt64s(dst []int64, src []byte, mt byte, first int64, n int) ([]int64, error) {
	switch mt {
	case mtZSTDNearestDelta, mtZSTDNearestDelta2:
		var err error
		if d.zbuf, err = d.zd.DecodeAll(src, d.zbuf[:0]); err != nil {
			return dst, fmt.Errorf("zstd: %w", err)
		}
		if mt == mtZSTDNearestDelta {
			return unmarshalNearestDelta(dst, d.zbuf, first, n)
		}
		return unmarshalNearestDelta2(dst, d.zbuf, first, n)
	case mtNearestDelta:
		return unmarshalNearestDelta(dst, src, first, n)
	case mtNearestDelta2:
		return unmarshalNearestDelta2(dst, src, first, n)
	case mtConst:
		if len(src) > 0 {
			return dst, fmt.Errorf("%d unexpected bytes in a const block", len(src))
		}
		for range n {
			dst = append(dst, first)
		}
		return dst, nil
	case mtDeltaConst:
		delta, m := binary.Uvarint(src)
		if m <= 0 || m != len(src) {
			return dst, errors.New("bad delta-const block")
		}
		v, dv := first, unzigzag(delta)
		for range n {
			dst = append(dst, v)
			v += dv
		}
		return dst, nil
	}
	return dst, fmt.Errorf("unknown marshal type %d", mt)
}

// unmarshalNearestDelta: first value, then n-1 varint deltas.
func unmarshalNearestDelta(dst []int64, src []byte, v int64, n int) ([]int64, error) {
	dst = append(dst, v)
	for i := 1; i < n; i++ {
		u, m := binary.Uvarint(src)
		if m <= 0 {
			return dst, errors.New("truncated delta")
		}
		src = src[m:]
		v += unzigzag(u)
		dst = append(dst, v)
	}
	if len(src) > 0 {
		return dst, fmt.Errorf("%d bytes left after %d deltas", len(src), n-1)
	}
	return dst, nil
}

// unmarshalNearestDelta2: first value, the first delta, then n-2 varint
// delta-of-deltas.
func unmarshalNearestDelta2(dst []int64, src []byte, v int64, n int) ([]int64, error) {
	if n < 2 {
		return dst, fmt.Errorf("delta2 encoding needs at least 2 values, got %d", n)
	}
	var d1 int64
	dst = append(dst, v)
	for i := 1; i < n; i++ {
		u, m := binary.Uvarint(src)
		if m <= 0 {
			return dst, errors.New("truncated delta")
		}
		src = src[m:]
		d1 += unzigzag(u)
		v += d1
		dst = append(dst, v)
	}
	if len(src) > 0 {
		return dst, fmt.Errorf("%d bytes left after %d deltas", len(src), n-1)
	}
	return dst, nil
}

// appendDecimalToFloat converts decimal mantissas with exponent e to floats,
// exactly like VictoriaMetrics' decimal.AppendDecimalToFloat.
func appendDecimalToFloat(dst []float64, va []int64, e int16) []float64 {
	n := len(dst)
	dst = append(dst, make([]float64, len(va))...)
	a := dst[n:]
	switch {
	case e == 0:
		for i, v := range va {
			a[i] = float64(v)
		}
	case e < 0:
		e10 := math.Pow10(int(-e))
		for i, v := range va {
			a[i] = float64(v) / e10
		}
	default:
		e10 := math.Pow10(int(e))
		for i, v := range va {
			a[i] = float64(v) * e10
		}
	}
	for i, v := range va {
		if v > decMax || v < decMin {
			switch v {
			case decInfPos:
				a[i] = math.Inf(1)
			case decInfNeg:
				a[i] = math.Inf(-1)
			default:
				a[i] = math.Float64frombits(value.StaleNaN)
			}
		}
	}
	return dst
}

func checkTimestamps(ts []int64, minTs, maxTs int64) error {
	if len(ts) == 0 {
		return nil
	}
	if ts[0] < minTs || ts[len(ts)-1] > maxTs {
		return fmt.Errorf("timestamps %d..%d outside the block's range %d..%d", ts[0], ts[len(ts)-1], minTs, maxTs)
	}
	for i := 1; i < len(ts); i++ {
		if ts[i] < ts[i-1] {
			return fmt.Errorf("timestamps out of order at row %d", i)
		}
	}
	return nil
}

// ensureNonDecreasing restores the order of lossily encoded timestamps, like
// VictoriaMetrics' encoding.EnsureNonDecreasingSequence.
func ensureNonDecreasing(a []int64, vMin, vMax int64) {
	if len(a) == 0 {
		return
	}
	a[0] = vMin
	for i := 1; i < len(a); i++ {
		if a[i] < a[i-1] {
			a[i] = a[i-1]
		}
	}
	for i := len(a) - 1; i >= 0 && a[i] > vMax; i-- {
		a[i] = vMax
	}
	a[len(a)-1] = vMax
}

// sortedUnique reports whether ts is strictly increasing (blocks can hold
// duplicate timestamps, see xorchunk.Resolve).
func sortedUnique(ts []int64) bool {
	for i := 1; i < len(ts); i++ {
		if ts[i] <= ts[i-1] {
			return false
		}
	}
	return true
}

func unmarshalBytes(src []byte) ([]byte, int) {
	n, m := binary.Uvarint(src)
	if m <= 0 || n > uint64(len(src)-m) {
		return nil, 0
	}
	return src[m : m+int(n)], m + int(n)
}

func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }
