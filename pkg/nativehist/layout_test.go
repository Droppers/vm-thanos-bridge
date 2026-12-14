package nativehist

import (
	"math"
	"strconv"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
)

// formatVMRange is VictoriaMetrics' fmtBuffer.formatVmrange.
func formatVMRange(lo, hi float64) string {
	b := strconv.AppendFloat(nil, lo, 'e', 3, 64)
	b = append(b, "..."...)
	return string(strconv.AppendFloat(b, hi, 'e', 3, 64))
}

// vmRWBucket is the vmrange VictoriaMetrics writes for bucket idx of a
// Prometheus native histogram (lib/prompb appendSpanBuckets).
func vmRWBucket(schema, idx int32, neg bool) string {
	ratio := math.Pow(2, -float64(schema))
	base := math.Pow(2, ratio)
	upper := math.Pow(base, float64(idx))
	lower := upper / base
	if neg {
		lower, upper = -upper, -lower
	}
	return formatVMRange(lower, upper)
}

// vmOTLPBucket is the vmrange VictoriaMetrics writes for OpenTelemetry bucket
// i of a span starting at offset (lib/protoparser/opentelemetry/pb pushSamples):
// (base^(offset+i), base^(offset+i+1)], Prometheus index offset+i+1.
func vmOTLPBucket(scale, offset int32, i int, neg bool) string {
	ratio := math.Pow(2, -float64(scale))
	base := math.Pow(2, ratio)
	bound := math.Pow(2, float64(offset)*ratio)
	lower := bound * math.Pow(base, float64(i))
	upper := lower * base
	if neg {
		return formatVMRange(-upper, -lower)
	}
	return formatVMRange(lower, upper)
}

func TestVictoriaMetricsLayout(t *testing.T) {
	if len(vmRangeIndex) != 488 || len(vmCustomValues) != 487 {
		t.Fatalf("got %d ranges and %d bounds, want 488 and 487", len(vmRangeIndex), len(vmCustomValues))
	}
	if vmCustomValues[0] != 1e-9 || vmCustomValues[486] != 1e18 {
		t.Fatalf("bounds from %g to %g, want 1e-9 to 1e18", vmCustomValues[0], vmCustomValues[486])
	}
	// From the VictoriaMetrics docs and a live vmsingle.
	for s, want := range map[string]int32{
		"0...1.000e-09":         0,
		"8.799e-01...1.000e+00": 162,
		"1.896e+00...2.154e+00": 168,
		"4.084e+02...4.642e+02": 210,
		"1.000e+18...+Inf":      487,
	} {
		b := parseVMRange(s, VictoriaMetrics)
		if b.kind != kindCustom || b.index != want {
			t.Errorf("%s: got %+v, want custom index %d", s, b, want)
			continue
		}
		// Bucket i covers (bound i-1, bound i].
		if want > 0 && want < 487 {
			if hi := mustParseFloat(s[len(s)-9:]); vmCustomValues[want] != hi {
				t.Errorf("%s: upper bound %g, want %g", s, vmCustomValues[want], hi)
			}
		}
	}
	// Not exponential, and not converted unless enabled.
	for s := range vmRangeIndex {
		if b := parseVMRange(s, Exponential); b.kind != kindUnsupported {
			t.Fatalf("%s parsed as %+v with only exponential layouts", s, b)
		}
	}
}

func TestParseExponential(t *testing.T) {
	for schema := histogram.ExponentialSchemaMin; schema <= histogram.ExponentialSchemaMax; schema++ {
		perPow2 := int32(math.Ldexp(1, int(max(schema, 0))))
		limit := 1000 * perPow2 // up to 2^±1000
		if schema < 0 {
			limit = 1000 >> -schema
		}
		step := max(limit/2000, 1)
		for idx := -limit; idx <= limit; idx += step {
			for _, neg := range []bool{false, true} {
				for _, s := range []string{vmRWBucket(schema, idx, neg), vmOTLPBucket(schema, idx-1, 0, neg), vmOTLPBucket(schema, idx-3, 2, neg)} {
					b := parseVMRange(s, Exponential)
					if b.kind != kindExp || b.schema != schema || b.index != idx || b.neg != neg {
						t.Fatalf("%s: got %+v, want schema %d index %d neg %v", s, b, schema, idx, neg)
					}
					if c := parseVMRange(s, VictoriaMetrics); c.kind != kindUnsupported {
						t.Fatalf("%s parsed as %+v with only the VictoriaMetrics layout", s, c)
					}
				}
			}
		}
	}
	for s, want := range map[string]bucket{
		formatVMRange(-math.Ldexp(1, -128), math.Ldexp(1, -128)): {kind: kindZero, threshold: math.Ldexp(1, -128)},
		formatVMRange(-0.001, 0.001):                             {kind: kindZero, threshold: 0.001},
		formatVMRange(math.Copysign(0, -1), 0):                   {kind: kindZero},
		"1.000e+00...1.500e+00":                                  {}, // no schema has this ratio
		"1.000e+00...+Inf":                                       {}, // not a bucket of any layout
		"5.000e-01...2.000e+00":                                  {}, // two buckets of schema 0
		"1.000e+00...2.001e+00":                                  {}, // beyond the rounding of 2
		"abc...def":                                              {}, // not numbers
		"1.0":                                                    {}, // no range
		vmOTLPBucket(9, 100, 0, false):                           {}, // scale 9: finer than Prometheus' schema 8
		vmRWBucket(-4, 60, false):                                {kind: kindExp, schema: -4, index: 60},
	} {
		if got := parseVMRange(s, Exponential|VictoriaMetrics); got != want {
			t.Errorf("%s: got %+v, want %+v", s, got, want)
		}
	}
}

func TestParseLayouts(t *testing.T) {
	for in, want := range map[string]Layouts{
		"": 0, "none": 0, "exponential": Exponential, "victoriametrics": VictoriaMetrics,
		"all": Exponential | VictoriaMetrics, "exponential, victoriametrics": Exponential | VictoriaMetrics,
	} {
		if got, err := ParseLayouts(in); err != nil || got != want {
			t.Errorf("%q: got %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseLayouts("classic"); err == nil {
		t.Error("unknown layout accepted")
	}
}
