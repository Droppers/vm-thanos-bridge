// Command shardcheck cross-checks pkg/shard against Thanos' storepb.ShardMatcher
// on random label sets and shard specs, and prints fixed vectors for
// pkg/shard/shard_test.go. Separate module so the bridge does not depend on Thanos.
//
//	cd hack/shardcheck && go run -tags slicelabels .
package main

import (
	"fmt"
	"math/rand"
	"os"
	"sync"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/thanos-io/thanos/pkg/store/labelpb"
	"github.com/thanos-io/thanos/pkg/store/storepb"

	"github.com/Droppers/vm-thanos-bridge/pkg/shard"
)

func main() {
	rnd := rand.New(rand.NewSource(1))
	names := []string{"__name__", "job", "instance", "namespace", "pod", "le", "prometheus_replica", "cluster", "container", "a"}
	pool := &sync.Pool{New: func() any { b := make([]byte, 0, 1024); return &b }}
	checked, mismatches := 0, 0
	for i := 0; i < 200000; i++ {
		b := labels.NewScratchBuilder(8)
		for _, n := range names {
			if rnd.Intn(3) > 0 {
				b.Add(n, fmt.Sprintf("v%d", rnd.Intn(50)))
			}
		}
		b.Sort()
		lset := b.Labels()
		var by []string
		for _, n := range names {
			if rnd.Intn(4) == 0 {
				by = append(by, n)
			}
		}
		total := int64(rnd.Intn(8)) // 0 = not sharded
		idx := int64(0)
		if total > 0 {
			idx = rnd.Int63n(total)
		}
		isBy := rnd.Intn(2) == 0
		var zl []labelpb.ZLabel
		lset.Range(func(l labels.Label) { zl = append(zl, labelpb.ZLabel{Name: l.Name, Value: l.Value}) })
		want := (&storepb.ShardInfo{ShardIndex: idx, TotalShards: total, By: isBy, Labels: by}).Matcher(pool).MatchesZLabels(zl)
		got := shard.New(isBy, by, total, idx).Matches(lset)
		checked++
		if got != want {
			mismatches++
			if mismatches < 5 {
				fmt.Println("MISMATCH", lset, isBy, by, total, idx, got, want)
			}
		}
		if i < 12 && total > 1 {
			fmt.Printf("\t{%q, %v, %#v, %d, %d, %v},\n", lset.String(), isBy, by, total, idx, want)
		}
	}
	fmt.Printf("checked %d cases, %d mismatches\n", checked, mismatches)
	if mismatches > 0 {
		os.Exit(1)
	}
}
