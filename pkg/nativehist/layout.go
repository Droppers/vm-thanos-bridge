// Package nativehist rebuilds Prometheus native histograms from the series
// VictoriaMetrics stores histograms as: <name>_bucket{vmrange="<lo>...<hi>"}
// with the count of each bucket, plus <name>_count and <name>_sum.
//
// Two bucket layouts end up as vmrange buckets, and each maps to one native
// histogram type:
//
//   - Exponential: Prometheus native histograms (remote write) and OpenTelemetry
//     exponential histograms, which VictoriaMetrics splits into one series per
//     bucket on ingestion. The bucket bounds are powers of 2^(2^-schema), so the
//     original schema and bucket indexes can be recovered from the vmrange
//     labels, and the histogram is rebuilt with its original layout.
//   - VictoriaMetrics: histograms of the VictoriaMetrics/metrics library (the
//     vm_* metrics, vmagent, vmalert, histogram_over_time and stream
//     aggregation). Their 18 buckets per power of ten are not powers of two, so
//     they become native histograms with custom buckets (NHCB). All of them use
//     the library's complete, fixed list of bounds, which keeps histograms of
//     different series aggregatable without losing buckets.
//
// The vmrange bounds are rounded to four significant digits, so exponential
// bounds are matched with a tolerance, and a bucket matches exactly one schema
// and index or none.
package nativehist

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
)

// LabelVMRange is the bucket label of VictoriaMetrics histograms.
const LabelVMRange = "vmrange"

// Layouts is a set of bucket layouts to convert.
type Layouts uint8

const (
	// Exponential converts power-of-two buckets (Prometheus and OpenTelemetry
	// native histograms) back to native histograms with their original schema.
	Exponential Layouts = 1 << iota
	// VictoriaMetrics converts VictoriaMetrics/metrics histograms to native
	// histograms with custom buckets.
	VictoriaMetrics
)

// ParseLayouts parses a comma-separated list: exponential, victoriametrics,
// all, or none (also the empty string).
func ParseLayouts(s string) (Layouts, error) {
	var l Layouts
	for _, p := range strings.Split(s, ",") {
		switch strings.TrimSpace(p) {
		case "", "none":
		case "exponential":
			l |= Exponential
		case "victoriametrics":
			l |= VictoriaMetrics
		case "all":
			l |= Exponential | VictoriaMetrics
		default:
			return 0, fmt.Errorf("unknown native histogram layout %q (want exponential, victoriametrics, all or none)", strings.TrimSpace(p))
		}
	}
	return l, nil
}

func (l Layouts) String() string {
	switch l {
	case 0:
		return "none"
	case Exponential:
		return "exponential"
	case VictoriaMetrics:
		return "victoriametrics"
	}
	return "exponential,victoriametrics"
}

// The bucket layout of the VictoriaMetrics/metrics library: 18 buckets per
// power of ten from 1e-9 to 1e18, a lower bucket 0...1e-9 and an upper bucket
// 1e18...+Inf. The bounds are generated exactly like the library does
// (repeated multiplication, formatted with %.3e), so the strings match.
const (
	vmE10Min            = -9
	vmE10Max            = 18
	vmBucketsPerDecimal = 18
	vmBucketsCount      = (vmE10Max - vmE10Min) * vmBucketsPerDecimal
)

var (
	// vmCustomValues are the custom bucket bounds (upper bounds, +Inf implied)
	// of the native histograms VictoriaMetrics histograms are converted to.
	vmCustomValues []float64
	// vmRangeIndex maps every vmrange of the layout to its custom bucket index.
	vmRangeIndex map[string]int32
)

func init() {
	vmRangeIndex = make(map[string]int32, vmBucketsCount+2)
	vmCustomValues = make([]float64, 0, vmBucketsCount+1)
	mult := math.Pow(10, 1.0/vmBucketsPerDecimal)
	v := math.Pow10(vmE10Min)
	start := fmt.Sprintf("%.3e", v)
	vmRangeIndex["0..."+start] = 0
	vmCustomValues = append(vmCustomValues, mustParseFloat(start))
	for i := range vmBucketsCount {
		v *= mult
		end := fmt.Sprintf("%.3e", v)
		vmRangeIndex[start+"..."+end] = int32(i + 1)
		vmCustomValues = append(vmCustomValues, mustParseFloat(end))
		start = end
	}
	vmRangeIndex[fmt.Sprintf("%.3e...+Inf", math.Pow10(vmE10Max))] = vmBucketsCount + 1
	for i := 1; i < len(vmCustomValues); i++ {
		if vmCustomValues[i] <= vmCustomValues[i-1] {
			panic("VictoriaMetrics bucket bounds are not increasing")
		}
	}
}

func mustParseFloat(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		panic(err)
	}
	return f
}

type bucketKind uint8

const (
	kindUnsupported bucketKind = iota
	kindExp                    // exponential bucket (schema, index, neg)
	kindZero                   // zero bucket of an exponential histogram (threshold)
	kindCustom                 // VictoriaMetrics layout (index into vmCustomValues)
)

// bucket is a parsed vmrange label.
type bucket struct {
	kind      bucketKind
	neg       bool
	schema    int32
	index     int32
	threshold float64
}

// roundsTo reports whether printed can be exact printed with four significant
// digits (%.3e): it is at most half a unit in the last digit away, with a
// little margin for the float arithmetic VictoriaMetrics computes bounds with
// (a bound right at a rounding midpoint may round either way). That is at
// most 5e-4 relative, while adjacent exponential bounds differ by at least
// 2^(2^-8)-1 = 2.7e-3, so a bound can't match two indexes.
func roundsTo(exact, printed float64) bool {
	m := max(math.Abs(exact), math.Abs(printed))
	if m == 0 || math.IsInf(m, 0) {
		return exact == printed
	}
	unit := math.Pow(10, math.Floor(math.Log10(m))-3)
	return math.Abs(exact-printed) <= 0.5*unit*(1+1e-6)
}

// parseVMRange classifies a vmrange label value. Layouts not in l are
// kindUnsupported.
func parseVMRange(s string, l Layouts) bucket {
	if l&VictoriaMetrics != 0 {
		if i, ok := vmRangeIndex[s]; ok {
			return bucket{kind: kindCustom, index: i}
		}
	}
	if l&Exponential == 0 {
		return bucket{}
	}
	loS, hiS, ok := strings.Cut(s, "...")
	if !ok {
		return bucket{}
	}
	lo, err := strconv.ParseFloat(loS, 64)
	if err != nil {
		return bucket{}
	}
	hi, err := strconv.ParseFloat(hiS, 64)
	if err != nil || math.IsNaN(lo) || math.IsNaN(hi) || math.IsInf(lo, 0) || math.IsInf(hi, 0) {
		return bucket{}
	}
	switch {
	case hi >= 0 && lo == -hi:
		// VictoriaMetrics writes the zero bucket as -threshold...threshold.
		return bucket{kind: kindZero, threshold: snapPow2(hi)}
	case lo > 0 && hi > lo:
		if schema, idx, ok := expIndex(lo, hi); ok {
			return bucket{kind: kindExp, schema: schema, index: idx}
		}
	case hi < 0 && lo < hi:
		// Negative buckets are written as -upper...-lower.
		if schema, idx, ok := expIndex(-hi, -lo); ok {
			return bucket{kind: kindExp, neg: true, schema: schema, index: idx}
		}
	}
	return bucket{}
}

// expIndex returns the schema and index of the exponential bucket (lo, hi]:
// lo = base^(index-1) and hi = base^index with base = 2^(2^-schema). It fails
// unless exactly one schema matches.
func expIndex(lo, hi float64) (schema, index int32, ok bool) {
	l2 := math.Log2(hi)
	for s := histogram.ExponentialSchemaMin; s <= histogram.ExponentialSchemaMax; s++ {
		perPow2 := math.Ldexp(1, int(s)) // buckets per power of two
		i := math.Round(l2 * perPow2)
		if math.Abs(i) > math.MaxInt32-1 {
			continue
		}
		if !roundsTo(math.Exp2(i/perPow2), hi) || !roundsTo(math.Exp2((i-1)/perPow2), lo) {
			continue
		}
		if ok {
			return 0, 0, false // ambiguous
		}
		schema, index, ok = s, int32(i), true
	}
	return schema, index, ok
}

// snapPow2 returns the power of two z was rounded from, if any. Prometheus'
// default zero threshold is 2^-128, printed as 2.939e-39.
func snapPow2(z float64) float64 {
	if z <= 0 || math.IsInf(z, 0) {
		return math.Abs(z)
	}
	if p := math.Exp2(math.Round(math.Log2(z))); roundsTo(p, z) {
		return p
	}
	return z
}

// defaultZeroThreshold is used for samples without a zero bucket in windows
// where no zero bucket shows the threshold (2^-128, Prometheus' default).
var defaultZeroThreshold = math.Ldexp(1, -128)
