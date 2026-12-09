package blockbuilder

import (
	"github.com/prometheus/prometheus/model/labels"

	"github.com/Droppers/vm-thanos-bridge/pkg/extsort"
)

const (
	// DefaultCoalesceSamples is the default sample budget of the coalescer
	// (16 bytes per sample: 32 MiB).
	DefaultCoalesceSamples = 2 << 20
	// Evicted entries are reused; keep a few, without large buffers.
	coalesceFree      = 1024
	coalesceFreeLimit = 4096 // samples
)

// coalescer joins the fragments of a series before they are encoded.
//
// VictoriaMetrics reads the storage blocks of a series one after another and
// hands them to its export workers (one per CPU), which write in 1 MiB
// batches: the fragments of a series mostly arrive right after each other, the
// others within about (workers x 1 MiB) of the export. The coalescer keeps the
// most recent series, up to maxSamples samples in at most maxSamples/128
// series (short series cost more in labels and bookkeeping than in samples),
// and passes on the oldest when a bound is exceeded, so most series are encoded
// once and need no merge in the external sort. Fragments arriving after their
// series was passed on are merged there, as before; a larger budget catches
// more of them when VictoriaMetrics has many CPUs.
type coalescer struct {
	maxSamples int
	maxSeries  int
	emit       func(labels.Labels, []int64, []float64) error

	byHash  map[uint64][]*pendingSeries
	queue   []*pendingSeries // oldest first, from head
	head    int
	samples int
	free    []*pendingSeries

	Joined int // fragments appended to a pending series
}

type pendingSeries struct {
	lbls labels.Labels
	hash uint64
	ts   []int64
	vs   []float64
}

func newCoalescer(maxSamples int, emit func(labels.Labels, []int64, []float64) error) *coalescer {
	return &coalescer{maxSamples: maxSamples, maxSeries: max(maxSamples/128, 1), emit: emit, byHash: map[uint64][]*pendingSeries{}}
}

// add takes a fragment (the slices are copied, lbls is retained).
func (c *coalescer) add(lbls labels.Labels, ts []int64, vs []float64) error {
	h := lbls.Hash()
	for _, p := range c.byHash[h] {
		if labels.Equal(p.lbls, lbls) {
			p.ts = append(p.ts, ts...)
			p.vs = append(p.vs, vs...)
			c.samples += len(ts)
			c.Joined++
			return c.evict(c.maxSamples, c.maxSeries)
		}
	}
	var p *pendingSeries
	if n := len(c.free); n > 0 {
		p, c.free = c.free[n-1], c.free[:n-1]
	} else {
		p = &pendingSeries{}
	}
	p.lbls, p.hash = lbls, h
	p.ts = append(p.ts[:0], ts...)
	p.vs = append(p.vs[:0], vs...)
	c.byHash[h] = append(c.byHash[h], p)
	c.queue = append(c.queue, p)
	c.samples += len(ts)
	return c.evict(c.maxSamples, c.maxSeries)
}

// flush passes on every pending series.
func (c *coalescer) flush() error { return c.evict(-1, 0) }

// evict passes on the oldest series until at most maxSamples samples in at
// most maxSeries series are pending.
func (c *coalescer) evict(maxSamples, maxSeries int) error {
	for (c.samples > maxSamples || len(c.queue)-c.head > maxSeries) && c.head < len(c.queue) {
		p := c.queue[c.head]
		c.queue[c.head] = nil
		c.head++
		if ps := c.byHash[p.hash]; len(ps) == 1 {
			delete(c.byHash, p.hash)
		} else {
			for i, q := range ps {
				if q == p {
					c.byHash[p.hash] = append(ps[:i], ps[i+1:]...)
					break
				}
			}
		}
		c.samples -= len(p.ts)
		ts, vs := p.ts, p.vs
		if !extsort.SortedUnique(ts) {
			ts, vs = extsort.SortSamples(ts, vs)
		}
		if err := c.emit(p.lbls, ts, vs); err != nil {
			return err
		}
		if len(c.free) < coalesceFree {
			p.lbls = labels.EmptyLabels()
			if cap(p.ts) > coalesceFreeLimit {
				p.ts, p.vs = nil, nil
			}
			c.free = append(c.free, p)
		}
	}
	if c.head > 4096 && c.head*2 > len(c.queue) {
		n := copy(c.queue, c.queue[c.head:])
		clear(c.queue[n:])
		c.queue, c.head = c.queue[:n], 0
	}
	return nil
}
