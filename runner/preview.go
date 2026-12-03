package runner

import (
	"sync"

	"github.com/openflange/openflange-go/stream"
)

// Preview is a bounded Tap that keeps the first Limit items produced at each
// tap point (every node output and every pipeline input). Memory is bounded
// by Limit × MaxItemBytes per point; once a point is full the runner stops
// calling the tap for it, so the steady-state overhead is zero.
//
//	pv := runner.NewPreview(20)
//	rep, err := runner.Run(ctx, plan, runner.Options{Tap: pv, ...})
//	items := pv.Items(runner.TapPoint{Node: "mask", Port: "email"})
type Preview struct {
	// Limit is the number of items kept per point.
	Limit int
	// MaxItemBytes skips the capture of larger items (they count as
	// truncated). 0 means 1 MiB.
	MaxItemBytes int
	// Only, when non-nil, restricts capture to the listed points.
	Only map[TapPoint]bool

	mu     sync.Mutex
	points map[TapPoint]*previewPoint
}

type previewPoint struct {
	items     []stream.Item
	truncated bool
}

// NewPreview creates a Preview keeping the first limit items per point.
func NewPreview(limit int) *Preview { return &Preview{Limit: limit} }

// Observe implements Tap.
func (p *Preview) Observe(at TapPoint, b stream.Batch) bool {
	if p.Only != nil && !p.Only[at] {
		return false
	}
	maxBytes := p.MaxItemBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.points == nil {
		p.points = map[TapPoint]*previewPoint{}
	}
	pt := p.points[at]
	if pt == nil {
		pt = &previewPoint{}
		p.points[at] = pt
	}
	for _, it := range b.All() {
		if len(pt.items) >= p.Limit {
			pt.truncated = true
			return false
		}
		if it.Len() > maxBytes {
			pt.truncated = true
			continue
		}
		pt.items = append(pt.items, it)
	}
	return len(pt.items) < p.Limit || !pt.truncated
}

// Items returns the items captured at a point.
func (p *Preview) Items(at TapPoint) []stream.Item {
	p.mu.Lock()
	defer p.mu.Unlock()
	if pt := p.points[at]; pt != nil {
		return append([]stream.Item(nil), pt.items...)
	}
	return nil
}

// Truncated reports whether more items than captured passed the point (or an
// oversized item was skipped).
func (p *Preview) Truncated(at TapPoint) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	pt := p.points[at]
	return pt != nil && pt.truncated
}

// Points lists every point that produced at least one batch.
func (p *Preview) Points() []TapPoint {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]TapPoint, 0, len(p.points))
	for at := range p.points {
		out = append(out, at)
	}
	return out
}
