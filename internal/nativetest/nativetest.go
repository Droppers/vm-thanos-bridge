// Package nativetest writes VictoriaMetrics' native export format for tests:
// lossless blocks with nearest-delta timestamps and values (the full decoder is
// tested in pkg/vm against every marshal type and a real VictoriaMetrics).
package nativetest

import (
	"encoding/binary"
	"net/http"
)

// ContentType is the Content-Type of /api/v1/export/native responses.
const ContentType = "VictoriaMetrics/native"

const mtNearestDelta = 6

func zz(v int64) uint64 { return uint64((v << 1) ^ (v >> 63)) }

func appendVarint(dst []byte, v int64) []byte { return binary.AppendUvarint(dst, zz(v)) }

func marshalTag(dst []byte, s string) []byte {
	for _, c := range []byte(s) {
		if c <= 2 {
			dst = append(dst, 0, '0'+c)
			continue
		}
		dst = append(dst, c)
	}
	return append(dst, 1)
}

// Block is one storage block of a series: its metric name and samples. Values
// are integers times 10^Scale, as VictoriaMetrics stores them.
type Block struct {
	Name      string
	Labels    []string // name, value, ...
	Ts        []int64
	Mantissas []int64
	Scale     int64
}

func (b Block) metricName() []byte {
	out := marshalTag(nil, b.Name)
	for i := 0; i+1 < len(b.Labels); i += 2 {
		out = marshalTag(marshalTag(out, b.Labels[i]), b.Labels[i+1])
	}
	return out
}

func deltas(a []int64) []byte {
	var out []byte
	for i := 1; i < len(a); i++ {
		out = appendVarint(out, a[i]-a[i-1])
	}
	return out
}

func (b Block) data() []byte {
	out := appendVarint(nil, b.Ts[0])
	out = appendVarint(out, b.Ts[len(b.Ts)-1])
	out = appendVarint(out, b.Mantissas[0])
	out = binary.AppendUvarint(out, uint64(len(b.Ts)))
	out = appendVarint(out, b.Scale)
	out = append(out, mtNearestDelta, mtNearestDelta, 64)
	ts, vs := deltas(b.Ts), deltas(b.Mantissas)
	out = binary.AppendUvarint(out, uint64(len(ts)))
	out = append(out, ts...)
	out = binary.AppendUvarint(out, uint64(len(vs)))
	return append(out, vs...)
}

// Stream is a complete export of the blocks for the time range [start, end] (ms).
func Stream(start, end int64, blocks ...Block) []byte {
	out := binary.BigEndian.AppendUint64(nil, zz(start))
	out = binary.BigEndian.AppendUint64(out, zz(end))
	for _, b := range blocks {
		mn, d := b.metricName(), b.data()
		out = binary.BigEndian.AppendUint32(out, uint32(len(mn)))
		out = append(out, mn...)
		out = binary.BigEndian.AppendUint32(out, uint32(len(d)))
		out = append(out, d...)
	}
	return out
}

// Write writes a native export response.
func Write(w http.ResponseWriter, start, end int64, blocks ...Block) {
	w.Header().Set("Content-Type", ContentType)
	_, _ = w.Write(Stream(start, end, blocks...))
}
