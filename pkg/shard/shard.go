// Package shard implements Thanos' vertical query sharding filter for StoreAPI
// Series() responses.
//
// The bridge applies it server-side and advertises SupportsSharding=true.
// Relying on Thanos Query to filter instead (SupportsSharding=false) is not
// safe: Thanos' proxy only filters single-series responses and passes batched
// responses (SeriesBatch) through unfiltered (pkg/store/proxy_merge.go, up to
// at least v0.42.5 / main as of 2026-12), so every shard would receive all
// series and query-frontend's merge would silently drop or mix samples.
//
// The algorithm matches github.com/thanos-io/thanos/pkg/store/storepb.ShardMatcher:
// xxhash64 over "name\xffvalue\xff" of the selected labels (in label order),
// modulo the shard count. hack/shardcheck cross-checks it against Thanos.
package shard

import (
	"github.com/cespare/xxhash/v2"
	"github.com/prometheus/prometheus/model/labels"
)

// Matcher decides whether a series belongs to one shard of a sharded query.
// A nil *Matcher matches everything. Not safe for concurrent use.
type Matcher struct {
	by     bool // true: hash only the listed labels (by); false: all except them (without)
	labels map[string]struct{}
	total  uint64
	index  uint64
	buf    []byte
}

// New returns a matcher, or nil when the request is not sharded (totalShards < 1).
func New(by bool, shardLabels []string, totalShards, shardIndex int64) *Matcher {
	if totalShards < 1 {
		return nil
	}
	m := &Matcher{by: by, labels: make(map[string]struct{}, len(shardLabels)), total: uint64(totalShards), index: uint64(shardIndex)}
	for _, l := range shardLabels {
		m.labels[l] = struct{}{}
	}
	return m
}

// Matches reports whether the series with the given (final, as sent) labels
// belongs to this shard.
func (m *Matcher) Matches(lset labels.Labels) bool {
	if m == nil {
		return true
	}
	m.buf = m.buf[:0]
	lset.Range(func(l labels.Label) {
		if _, listed := m.labels[l.Name]; listed == m.by {
			m.buf = append(m.buf, l.Name...)
			m.buf = append(m.buf, '\xff')
			m.buf = append(m.buf, l.Value...)
			m.buf = append(m.buf, '\xff')
		}
	})
	return xxhash.Sum64(m.buf)%m.total == m.index
}
