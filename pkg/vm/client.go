// Package vm is a small streaming client for the VictoriaMetrics HTTP API, single-node or
// cluster (vmselect: use http://vmselect:8481/select/<accountID>/prometheus as base URL).
//
// Only the endpoints needed by the bridge are implemented:
//   - /api/v1/export          (raw samples, JSON lines, streamed)
//   - /api/v1/series          (label sets)
//   - /api/v1/labels          (label names)
//   - /api/v1/label/x/values  (label values)
package vm

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/valyala/fastjson"

	"github.com/Droppers/vm-thanos-bridge/pkg/xorchunk"
)

// AllSeriesSelector selects every series. VictoriaMetrics requires at least one
// matcher that does not match the empty string.
const AllSeriesSelector = `{__name__!=""}`

// Client talks to a VictoriaMetrics single-node instance.
type Client struct {
	base *url.URL
	hc   *http.Client
}

// New returns a client for the VictoriaMetrics instance at base (e.g. http://localhost:8428).
func New(base string, timeout time.Duration) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(base, "/"))
	if err != nil {
		return nil, fmt.Errorf("parse vm url: %w", err)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 32
	// Export responses are large and compress well, but on localhost compression
	// only costs CPU on both sides.
	tr.DisableCompression = true
	return &Client{base: u, hc: &http.Client{Transport: tr, Timeout: timeout}}, nil
}

// Series is one exported series. Slices are only valid during the callback.
type Series struct {
	Labels     labels.Labels
	Timestamps []int64
	Values     []float64
}

// FormatTime renders a millisecond timestamp the way VictoriaMetrics expects it
// (unix seconds with millisecond precision).
func FormatTime(ms int64) string {
	sign, u := "", uint64(ms)
	if ms < 0 {
		sign, u = "-", uint64(-(ms+1))+1 // also correct for math.MinInt64
	}
	return fmt.Sprintf("%s%d.%03d", sign, u/1000, u%1000)
}

// IsCluster reports whether the base URL points at vmselect (/select/<tenant>/...).
func (c *Client) IsCluster() bool { return strings.Contains(c.base.Path, "/select/") }

// post sends a request to path, in its escaped form, below the base URL.
func (c *Client) post(ctx context.Context, path string, form url.Values) (*http.Response, error) {
	// vmselect otherwise answers with whatever the reachable vmstorage nodes have when
	// some are down (marked only by "isPartial" in JSON responses, not at all in exports
	// of listed names): fail instead. Single-node VictoriaMetrics ignores the argument.
	form.Set("deny_partial_response", "1")
	u := *c.base
	u.RawPath = u.EscapedPath() + path
	var err error
	if u.Path, err = url.PathUnescape(u.RawPath); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", "vm-thanos-bridge")
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, &StatusError{Path: path, Code: resp.StatusCode, msg: fmt.Sprintf("%s: unexpected status %s: %s", path, resp.Status, strings.TrimSpace(string(b)))}
	}
	return resp, nil
}

// StatusError is a non-2xx answer from VictoriaMetrics.
type StatusError struct {
	Path string
	Code int
	msg  string
}

func (e *StatusError) Error() string { return e.msg }

// Healthy returns nil if VictoriaMetrics answers on /health.
func (c *Client) Healthy(ctx context.Context) error {
	u := *c.base
	if i := strings.Index(u.Path, "/select/"); i >= 0 {
		u.Path = u.Path[:i] // vmselect serves /health at its root only
	}
	u.Path += "/health"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("vm health: %s", resp.Status)
	}
	return nil
}

// Export streams raw samples for all series matching any of the selectors in
// [startMs, endMs] (both inclusive). The callback must not retain the Series
// slices; Labels are safe to retain.
//
// VictoriaMetrics returns exactly one line per series with time-sorted
// samples, but has to group all matching series in memory to do so. Use
// ExportFragments for large exports. Staleness markers are exported as JSON
// null and are mapped back to Prometheus' StaleNaN.
func (c *Client) Export(ctx context.Context, selectors []string, startMs, endMs int64, fn func(*Series) error) error {
	return c.export(ctx, selectors, startMs, endMs, false, fn)
}

// ExportFragments is like Export but passes reduce_mem_usage=1: VictoriaMetrics
// streams storage blocks as it finds them, so its memory stays flat
// regardless of the number of series, but a series can arrive as several
// (possibly overlapping) fragments that the caller must merge.
func (c *Client) ExportFragments(ctx context.Context, selectors []string, startMs, endMs int64, fn func(*Series) error) error {
	return c.export(ctx, selectors, startMs, endMs, true, fn)
}

func (c *Client) export(ctx context.Context, selectors []string, startMs, endMs int64, reduceMem bool, fn func(*Series) error) error {
	form := url.Values{}
	if reduceMem {
		form.Set("reduce_mem_usage", "1")
	}
	for _, s := range selectors {
		form.Add("match[]", s)
	}
	form.Set("start", FormatTime(startMs))
	form.Set("end", FormatTime(endMs))

	resp, err := c.post(ctx, "/api/v1/export", form)
	if err != nil {
		return err
	}
	complete := false
	defer func() {
		if complete {
			_, _ = io.Copy(io.Discard, resp.Body) // let the connection be reused
		}
		// Otherwise close right away: draining a large export after an early
		// error (sample limit, cancelled caller) would keep VM and us busy.
		_ = resp.Body.Close()
	}()

	r := getExportReader(resp.Body)
	defer putExportReader(r)
	var (
		p    fastjson.Parser
		sb   = newScratch()
		s    Series
		line []byte
	)
	for {
		line, err = readLine(r, line[:0])
		if err == io.EOF {
			if len(line) == 0 {
				complete = true
				return nil
			}
		} else if err != nil {
			return fmt.Errorf("read export stream: %w", err)
		}
		if len(line) == 0 {
			continue
		}
		v, perr := p.ParseBytes(line)
		if perr != nil {
			return fmt.Errorf("parse export line: %w", perr)
		}
		if err := decodeSeries(v, &sb, &s); err != nil {
			return err
		}
		if len(s.Timestamps) > 0 {
			if err := fn(&s); err != nil {
				return err
			}
		}
		if err == io.EOF {
			complete = true
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// exportReadBuffer is the read buffer of an export response.
const exportReadBuffer = 1 << 20

// exportReaders holds the read buffers of finished exports. Allocating a new
// 1 MiB buffer per export was three quarters of the bytes the bridge
// allocated under alert load (many small exports), and most of its GC work.
var exportReaders = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, exportReadBuffer) }}

func getExportReader(r io.Reader) *bufio.Reader {
	br := exportReaders.Get().(*bufio.Reader)
	br.Reset(r)
	return br
}

func putExportReader(br *bufio.Reader) {
	br.Reset(nil) // don't keep the response body reachable
	exportReaders.Put(br)
}

// newScratch returns a ScratchBuilder that copies (and interns) added strings,
// because we add zero-copy views into the JSON parser's buffer.
func newScratch() labels.ScratchBuilder {
	sb := labels.NewScratchBuilder(32)
	sb.SetUnsafeAdd(true)
	return sb
}

// ExportFormat selects the export endpoint used for window exports.
type ExportFormat string

const (
	// FormatJSON: /api/v1/export with reduce_mem_usage=1 (JSON lines).
	FormatJSON ExportFormat = "json"
	// FormatNative: /api/v1/export/native (VictoriaMetrics' storage blocks as
	// stored; much cheaper for both sides, but not a documented stable format).
	FormatNative ExportFormat = "native"
)

// ParseExportFormat validates a format name.
func ParseExportFormat(s string) (ExportFormat, error) {
	switch f := ExportFormat(s); f {
	case FormatJSON, FormatNative:
		return f, nil
	}
	return "", fmt.Errorf("unknown export format %q (json or native)", s)
}

// ExportWindow streams all series for [startMs, endMs] in one request. Both
// formats can deliver fragments; the native export can include samples outside
// the range, which the block builder clips.
func (c *Client) ExportWindow(ctx context.Context, startMs, endMs int64, format ExportFormat, fn func(*Series) error) error {
	if format == FormatNative {
		return c.ExportNative(ctx, []string{AllSeriesSelector}, startMs, endMs, fn)
	}
	return c.ExportFragments(ctx, []string{AllSeriesSelector}, startMs, endMs, fn)
}

func readLine(r *bufio.Reader, buf []byte) ([]byte, error) {
	for {
		chunk, err := r.ReadSlice('\n')
		buf = append(buf, chunk...)
		if err == bufio.ErrBufferFull {
			continue
		}
		if n := len(buf); n > 0 && buf[n-1] == '\n' {
			buf = buf[:n-1]
		}
		return buf, err
	}
}

func yolo(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// validUTF8 returns s with invalid UTF-8 bytes replaced by U+FFFD.
// VictoriaMetrics accepts such label values, but gRPC messages can't have them.
// Everything read from VictoriaMetrics goes through this, so queries and blocks
// have the same labels.
func validUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return string([]rune(s)) // byte by byte, like encoding/json
}

func decodeSeries(v *fastjson.Value, sb *labels.ScratchBuilder, s *Series) error {
	metric := v.GetObject("metric")
	if metric == nil {
		return errors.New("export line without metric")
	}
	sb.Reset()
	// The byte slices point into the parser's buffer, which stays valid until the
	// next ParseBytes call; ScratchBuilder.Labels() copies them into one string.
	metric.Visit(func(k []byte, lv *fastjson.Value) {
		vb := lv.GetStringBytes()
		if len(vb) == 0 {
			return
		}
		sb.Add(validUTF8(yolo(k)), validUTF8(yolo(vb)))
	})
	sb.Sort()
	s.Labels = sb.Labels()

	ts := v.GetArray("timestamps")
	vals := v.GetArray("values")
	if len(ts) != len(vals) {
		return fmt.Errorf("series %s: %d timestamps but %d values", s.Labels, len(ts), len(vals))
	}
	s.Timestamps = s.Timestamps[:0]
	s.Values = s.Values[:0]
	sorted := true
	for i := range ts {
		t, err := ts[i].Int64()
		if err != nil {
			return fmt.Errorf("series %s: bad timestamp: %w", s.Labels, err)
		}
		f, err := decodeValue(vals[i])
		if err != nil {
			return fmt.Errorf("series %s: %w", s.Labels, err)
		}
		if n := len(s.Timestamps); n > 0 && t <= s.Timestamps[n-1] {
			sorted = false
		}
		s.Timestamps = append(s.Timestamps, t)
		s.Values = append(s.Values, f)
	}
	if !sorted {
		sortDedup(s)
	}
	return nil
}

func decodeValue(v *fastjson.Value) (float64, error) {
	switch v.Type() {
	case fastjson.TypeNumber:
		return v.Float64()
	case fastjson.TypeNull:
		return math.Float64frombits(value.StaleNaN), nil
	case fastjson.TypeString:
		switch s := yolo(v.GetStringBytes()); s {
		case "Infinity", "+Inf", "Inf":
			return math.Inf(1), nil
		case "-Infinity", "-Inf":
			return math.Inf(-1), nil
		case "NaN":
			return math.NaN(), nil
		default:
			return strconv.ParseFloat(s, 64)
		}
	default:
		return 0, fmt.Errorf("unexpected value type %s", v.Type())
	}
}

// sortDedup sorts samples by time; duplicate timestamps are resolved
// independently of their order (xorchunk.Resolve).
func sortDedup(s *Series) {
	if !slices.IsSorted(s.Timestamps) {
		sortDedupSlow(s)
		return
	}
	// Already in order (always the case for VictoriaMetrics' storage blocks):
	// fold runs of equal timestamps in place, like the stable sort below.
	ts, vs := s.Timestamps, s.Values
	n := 0
	for i := range ts {
		if n > 0 && ts[n-1] == ts[i] {
			vs[n-1] = xorchunk.Resolve(vs[n-1], vs[i])
			continue
		}
		ts[n], vs[n] = ts[i], vs[i]
		n++
	}
	s.Timestamps, s.Values = ts[:n], vs[:n]
}

// sortDedupSlow sorts samples by timestamp (stable) and resolves duplicates.
func sortDedupSlow(s *Series) {
	idx := make([]int, len(s.Timestamps))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(a, b int) int {
		switch {
		case s.Timestamps[a] < s.Timestamps[b]:
			return -1
		case s.Timestamps[a] > s.Timestamps[b]:
			return 1
		}
		return 0
	})
	ts := make([]int64, 0, len(idx))
	vs := make([]float64, 0, len(idx))
	for _, i := range idx {
		if n := len(ts); n > 0 && ts[n-1] == s.Timestamps[i] {
			vs[n-1] = xorchunk.Resolve(vs[n-1], s.Values[i])
			continue
		}
		ts = append(ts, s.Timestamps[i])
		vs = append(vs, s.Values[i])
	}
	s.Timestamps, s.Values = ts, vs
}

// errPartial reports a partial vmselect response (some vmstorage nodes unavailable),
// in case deny_partial_response was not honoured.
func errPartial(path string) error {
	return fmt.Errorf("%s: partial response (some vmstorage nodes are unavailable)", path)
}

// SeriesLabels returns label sets of series matching the selectors in the time range.
func (c *Client) SeriesLabels(ctx context.Context, selectors []string, startMs, endMs int64, limit int) ([]labels.Labels, error) {
	var out []labels.Labels
	if err := c.StreamSeriesLabels(ctx, selectors, startMs, endMs, limit, func(l labels.Labels) error {
		out = append(out, l)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// HasSamples reports whether any series has a sample in [startMs, endMs].
func (c *Client) HasSamples(ctx context.Context, startMs, endMs int64) (bool, error) {
	found := errors.New("found")
	err := c.ExportWindow(ctx, startMs, endMs, FormatJSON, func(s *Series) error {
		if len(s.Timestamps) > 0 {
			return found // ends the export
		}
		return nil
	})
	if errors.Is(err, found) {
		return true, nil
	}
	return false, err
}

// StreamSeriesLabels reads the label sets one at a time. The caller must handle
// an error even after receiving labels, since status fields can follow data.
func (c *Client) StreamSeriesLabels(ctx context.Context, selectors []string, startMs, endMs int64, limit int, emit func(labels.Labels) error) error {
	form := timeForm(selectors, startMs, endMs, limit)
	resp, err := c.post(ctx, "/api/v1/series", form)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	d := json.NewDecoder(resp.Body)
	start, err := d.Token()
	if err != nil {
		return fmt.Errorf("parse series response: %w", err)
	}
	if start != json.Delim('{') {
		return errors.New("parse series response: expected an object")
	}
	var status, message string
	var partial bool
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return fmt.Errorf("parse series response: %w", err)
		}
		switch key {
		case "status":
			err = d.Decode(&status)
		case "error":
			err = d.Decode(&message)
		case "isPartial":
			err = d.Decode(&partial)
		case "data":
			err = readSeriesLabelData(d, emit)
		default:
			var unused json.RawMessage
			err = d.Decode(&unused)
		}
		if err != nil {
			return fmt.Errorf("parse series response: %w", err)
		}
	}
	if _, err := d.Token(); err != nil { // closing brace
		return fmt.Errorf("parse series response: %w", err)
	}
	var extra json.RawMessage
	if err := d.Decode(&extra); err != io.EOF {
		if err == nil {
			err = errors.New("unexpected data after response")
		}
		return fmt.Errorf("parse series response: %w", err)
	}
	if status != "success" {
		return fmt.Errorf("series: status %q: %s", status, message)
	}
	if partial {
		return errPartial("/api/v1/series")
	}
	return nil
}

func readSeriesLabelData(d *json.Decoder, emit func(labels.Labels) error) error {
	start, err := d.Token()
	if err != nil {
		return err
	}
	if start == nil { // null is an empty result
		return nil
	}
	if start != json.Delim('[') {
		return errors.New("expected a series array")
	}
	sb := labels.NewScratchBuilder(32)
	m := make(map[string]string)
	for d.More() {
		clear(m)
		if err := d.Decode(&m); err != nil {
			return err
		}
		if m == nil {
			return errors.New("expected a label set")
		}
		sb.Reset()
		for k, v := range m {
			if v != "" {
				sb.Add(k, v)
			}
		}
		sb.Sort()
		if err := emit(sb.Labels()); err != nil {
			return err
		}
	}
	_, err = d.Token() // closing bracket
	return err
}

// LabelNames returns label names of series matching the selectors (all series if none).
func (c *Client) LabelNames(ctx context.Context, selectors []string, startMs, endMs int64, limit int) ([]string, error) {
	return c.stringList(ctx, "/api/v1/labels", timeForm(selectors, startMs, endMs, limit))
}

// LabelValues returns values of label name for series matching the selectors (all series if none).
func (c *Client) LabelValues(ctx context.Context, name string, selectors []string, startMs, endMs int64, limit int) ([]string, error) {
	return c.stringList(ctx, "/api/v1/label/"+url.PathEscape(name)+"/values", timeForm(selectors, startMs, endMs, limit))
}

func (c *Client) stringList(ctx context.Context, path string, form url.Values) ([]string, error) {
	resp, err := c.post(ctx, path, form)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var p fastjson.Parser
	v, err := p.ParseBytes(body)
	if err != nil {
		return nil, fmt.Errorf("parse %s response: %w", path, err)
	}
	if st := string(v.GetStringBytes("status")); st != "success" {
		return nil, fmt.Errorf("%s: status %q: %s", path, st, v.GetStringBytes("error"))
	}
	if v.GetBool("isPartial") {
		return nil, errPartial(path)
	}
	data := v.GetArray("data")
	out := make([]string, 0, len(data))
	for _, item := range data {
		out = append(out, validUTF8(string(item.GetStringBytes())))
	}
	return out, nil
}

func timeForm(selectors []string, startMs, endMs int64, limit int) url.Values {
	form := url.Values{}
	for _, s := range selectors {
		form.Add("match[]", s)
	}
	form.Set("start", FormatTime(startMs))
	form.Set("end", FormatTime(endMs))
	if limit > 0 {
		form.Set("limit", strconv.Itoa(limit))
	}
	return form
}

// Selector renders Prometheus matchers as a VictoriaMetrics series selector.
// If every matcher matches the empty string, a {__name__!=""} matcher is added
// because VictoriaMetrics (like Prometheus) rejects such selectors.
func Selector(ms []*labels.Matcher) string {
	var b strings.Builder
	b.WriteByte('{')
	nonEmpty := false
	for i, m := range ms {
		if i > 0 {
			b.WriteByte(',')
		}
		writeLabelName(&b, m.Name)
		b.WriteString(m.Type.String())
		writeQuoted(&b, m.Value)
		if !m.Matches("") {
			nonEmpty = true
		}
	}
	if !nonEmpty {
		if len(ms) > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`__name__!=""`)
	}
	b.WriteByte('}')
	return b.String()
}

func isLegacyName(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return false
	}
	return true
}

func writeLabelName(b *strings.Builder, name string) {
	if isLegacyName(name) {
		b.WriteString(name)
		return
	}
	writeQuoted(b, name)
}

func writeQuoted(b *strings.Builder, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
}
