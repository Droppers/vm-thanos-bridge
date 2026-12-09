package blockbuilder

import (
	"fmt"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
)

func TestCoalescerBounds(t *testing.T) {
	emitted := map[string][]int64{}
	maxPending := 0
	var c *coalescer
	c = newCoalescer(1000*128, func(l labels.Labels, ts []int64, vs []float64) error {
		if _, dup := emitted[l.String()]; dup {
			emitted[l.String()+" again"] = slices.Clone(ts)
		} else {
			emitted[l.String()] = slices.Clone(ts)
		}
		return nil
	})
	add := func(i int, ts ...int64) {
		t.Helper()
		if err := c.add(labels.FromStrings("s", fmt.Sprint(i)), ts, make([]float64, len(ts))); err != nil {
			t.Fatal(err)
		}
		maxPending = max(maxPending, len(c.queue)-c.head)
	}
	// Many short series: the series bound applies, not the sample budget.
	for i := range 100_000 {
		add(i, 1)
	}
	if maxPending > c.maxSeries || len(c.free) > coalesceFree {
		t.Fatalf("pending %d (max %d), free %d (max %d)", maxPending, c.maxSeries, len(c.free), coalesceFree)
	}
	// Fragments: adjacent ones are joined (and sorted), one arriving after its
	// series was passed on is passed on separately.
	add(-1, 5, 6)
	add(-1, 2, 3)
	for i := range 1000 { // 1000 more series: series -1 is evicted
		add(1_000_000+i, 1, 2)
	}
	add(-1, 9)
	if err := c.flush(); err != nil {
		t.Fatal(err)
	}
	if got := emitted[`{s="-1"}`]; !slices.Equal(got, []int64{2, 3, 5, 6}) {
		t.Fatalf("joined fragments: %v", got)
	}
	if got := emitted[`{s="-1"} again`]; !slices.Equal(got, []int64{9}) {
		t.Fatalf("late fragment: %v", got)
	}
	if len(emitted) != 100_000+1+1000+1 || c.Joined != 1 {
		t.Fatalf("%d series emitted, %d joined", len(emitted), c.Joined)
	}
}
