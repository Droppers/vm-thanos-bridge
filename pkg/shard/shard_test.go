package shard

import (
	"testing"

	"github.com/prometheus/prometheus/promql/parser"
)

var promql = parser.NewParser(parser.Options{})

// Vectors produced by hack/shardcheck from Thanos v0.42.5 storepb.ShardMatcher.
var vectors = []struct {
	lset   string
	by     bool
	labels []string
	total  int64
	index  int64
	want   bool
}{
	{"{__name__=\"v37\", a=\"v37\", cluster=\"v28\", container=\"v11\", instance=\"v18\", job=\"v9\", le=\"v11\", namespace=\"v40\", pod=\"v0\"}", true, []string{"namespace", "container"}, 7, 4, false},
	{"{__name__=\"v31\", a=\"v3\", cluster=\"v47\", container=\"v24\", instance=\"v37\", le=\"v40\", namespace=\"v35\", prometheus_replica=\"v13\"}", false, []string{"pod", "prometheus_replica"}, 3, 0, true},
	{"{a=\"v20\", container=\"v13\", instance=\"v2\", job=\"v28\", le=\"v18\", namespace=\"v46\", pod=\"v26\"}", true, []string(nil), 6, 3, true},
	{"{__name__=\"v40\", a=\"v48\", cluster=\"v10\", container=\"v40\", job=\"v2\", le=\"v15\", namespace=\"v48\", prometheus_replica=\"v37\"}", false, []string{"namespace"}, 2, 0, true},
	{"{__name__=\"v14\", job=\"v33\", le=\"v31\", pod=\"v8\", prometheus_replica=\"v4\"}", false, []string{"__name__", "instance", "prometheus_replica", "cluster"}, 7, 6, false},
	{"{__name__=\"v13\", a=\"v45\", cluster=\"v20\", instance=\"v33\", job=\"v9\", le=\"v10\", prometheus_replica=\"v12\"}", true, []string{"job", "instance", "pod", "container"}, 2, 1, false},
	{"{__name__=\"v11\", a=\"v46\", cluster=\"v17\", instance=\"v6\", job=\"v38\", namespace=\"v7\", pod=\"v2\", prometheus_replica=\"v3\"}", true, []string{"job", "instance", "namespace", "cluster", "container"}, 2, 0, true},
	{"{cluster=\"v15\", container=\"v14\", instance=\"v16\", namespace=\"v39\", pod=\"v33\", prometheus_replica=\"v35\"}", true, []string{"job", "instance", "namespace"}, 5, 0, true},
	{"{__name__=\"v22\", a=\"v17\", cluster=\"v2\", container=\"v22\", job=\"v45\"}", true, []string{"pod"}, 7, 2, false},
	{"{cluster=\"v17\", job=\"v8\", le=\"v24\", namespace=\"v3\", pod=\"v34\", prometheus_replica=\"v37\"}", true, []string{"namespace"}, 7, 1, false},
	{"{__name__=\"v27\", a=\"v18\", cluster=\"v28\", container=\"v11\", le=\"v37\", namespace=\"v5\", pod=\"v39\"}", true, []string{"namespace", "pod", "cluster"}, 4, 3, false},
}

func TestMatchesThanosVectors(t *testing.T) {
	for _, v := range vectors {
		lset, err := promql.ParseMetric(v.lset)
		if err != nil {
			t.Fatal(err)
		}
		if got := New(v.by, v.labels, v.total, v.index).Matches(lset); got != v.want {
			t.Errorf("%s by=%v %v %d/%d: got %v, want %v", v.lset, v.by, v.labels, v.index, v.total, got, v.want)
		}
	}
}

func TestEveryShardGetsEachSeriesOnce(t *testing.T) {
	for _, s := range []string{`{__name__="up", job="a"}`, `{__name__="up", job="b", instance="x"}`, `{}`} {
		lset, _ := promql.ParseMetric(s)
		for _, by := range []bool{true, false} {
			n := 0
			for i := int64(0); i < 4; i++ {
				if New(by, []string{"job"}, 4, i).Matches(lset) {
					n++
				}
			}
			if n != 1 {
				t.Errorf("%s by=%v: in %d shards", s, by, n)
			}
		}
		if !New(true, nil, 0, 0).Matches(lset) {
			t.Error("unsharded request must match everything")
		}
	}
}
