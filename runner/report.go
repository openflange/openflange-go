package runner

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/pipeline"
	"github.com/openflange/openflange-go/stream"
)

// State is a run or node state.
type State string

// Run and node states.
const (
	Pending   State = "pending"
	Running   State = "running"
	Completed State = "completed"
	Failed    State = "failed"
	Cancelled State = "cancelled"
)

// PortState is the state of one port during/after a run.
type PortState string

// Port states.
const (
	PortDisconnected PortState = "disconnected"
	PortConnected    PortState = "connected" // connected, no data yet
	PortActive       PortState = "active"
	PortCompleted    PortState = "completed"
	PortFailed       PortState = "failed"
)

// Report is the run report of baseline §3. It marshals to exactly that JSON
// shape: {runId, state, startedAt, durationMs, error, partialOutput, nodes,
// conversions}.
type Report struct {
	RunID         string                 `json:"runId"`
	State         State                  `json:"state"`
	StartedAt     time.Time              `json:"startedAt"`
	DurationMs    int64                  `json:"durationMs"`
	Error         *errs.Error            `json:"error,omitempty"`
	PartialOutput bool                   `json:"partialOutput"`
	Nodes         map[string]*NodeReport `json:"nodes"`
	Conversions   []pipeline.Conversion  `json:"conversions"`

	// Inputs and Outputs hold the counters of the pipeline's external ports.
	// They are not part of the baseline JSON shape.
	Inputs  map[string]*PortReport `json:"-"`
	Outputs map[string]*PortReport `json:"-"`
	// Duration is the precise run duration.
	Duration time.Duration `json:"-"`
	// Buffers reports, per internal edge ("from -> to"), the capacity of its
	// bounded buffer and the largest number of batches ever queued in it.
	// Not part of the JSON shape; used to verify bounded memory.
	Buffers map[string]BufferReport `json:"-"`
}

// BufferReport describes the bounded buffer of one edge, in batches.
type BufferReport struct {
	Capacity  int
	HighWater int
}

// NodeReport is the per-node part of a Report. Nested nodes of composites
// appear under their path, e.g. "outer/inner".
type NodeReport struct {
	State      State          `json:"state"`
	DurationMs int64          `json:"durationMs"`
	Ports      PortsReport    `json:"ports"`
	Usage      map[string]any `json:"usage,omitempty"`
	// Batch holds the batch statistics of a node in batch mode.
	Batch *BatchReport `json:"batch,omitempty"`
}

// BatchReport describes how a node in batch mode received its input
// (pipeline/v0.1 section 10; experimental). Every delivered batch is counted
// under exactly one of the three flush reasons.
type BatchReport struct {
	// Batches is the number of batches delivered to the implementation.
	Batches int `json:"batches"`
	// MaxBatchItems is the size of the largest batch and AvgBatchItems the
	// mean size (items delivered / batches; 0 when there was none).
	MaxBatchItems int     `json:"maxBatchItems"`
	AvgBatchItems float64 `json:"avgBatchItems"`
	// WaitFlushes counts batches delivered below maxItems because maxWaitMs
	// had elapsed (with maxWaitMs 0: every batch that was neither full nor
	// the remainder), MaxFlushes those that held maxItems items, EOFFlushes
	// the remainder at the end of the input.
	WaitFlushes int `json:"waitFlushes"`
	MaxFlushes  int `json:"maxFlushes"`
	EOFFlushes  int `json:"eofFlushes"`
	// HighWaterItems is the largest number of items held for the node at one
	// time: the batch in flight plus the accumulating one (≤ 2 × maxItems).
	HighWaterItems int `json:"highWaterItems"`
}

// PortsReport groups port reports by direction.
type PortsReport struct {
	Inputs  map[string]*PortReport `json:"inputs"`
	Outputs map[string]*PortReport `json:"outputs"`
}

// PortReport holds the final state and counters of one port. Bytes counts
// item payload bytes (excluding NDJSON line terminators).
type PortReport struct {
	State   PortState `json:"state"`
	Records int64     `json:"records"`
	Bytes   int64     `json:"bytes"`
}

// portStat is the live counter behind a PortReport.
type portStat struct {
	stream.Counter
	state atomic.Int32 // index into portStates
}

var portStates = []PortState{PortDisconnected, PortConnected, PortActive, PortCompleted, PortFailed}

const (
	psDisconnected int32 = iota
	psConnected
	psActive
	psCompleted
	psFailed
)

func (p *portStat) add(b stream.Batch) {
	p.Counter.Add(b)
	if p.state.Load() == psConnected {
		p.state.CompareAndSwap(psConnected, psActive)
	}
}

func (p *portStat) finish(ok bool) {
	s := p.state.Load()
	if s == psDisconnected || s == psCompleted || s == psFailed {
		return
	}
	if ok {
		p.state.Store(psCompleted)
	} else {
		p.state.Store(psFailed)
	}
}

func (p *portStat) report() *PortReport {
	return &PortReport{State: portStates[p.state.Load()], Records: p.Records(), Bytes: p.Bytes()}
}

func newStat(enabled bool) *portStat {
	p := &portStat{}
	if enabled {
		p.state.Store(psConnected)
	}
	return p
}

// nodeRun is the live state of one node.
type nodeRun struct {
	id      string
	plan    *pipeline.Node
	state   atomic.Value // State
	started atomic.Int64 // unix nanos
	ended   atomic.Int64
	ins     map[string]*portStat
	outs    map[string]*portStat
	mu      sync.Mutex
	usage   map[string]any
	// open counts consumers of this node's outputs that are still reading.
	open atomic.Int32
	// one-to-one enforcement
	oneIn, oneOut *portStat
	spool         adapter.SpoolSlot // batch mode: the adapter's hook into the slicer
	slicer        *stream.Slicer    // batch mode: the slicer in front of the node
}

func (n *nodeRun) addUsage(u map[string]any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.usage == nil {
		n.usage = map[string]any{}
	}
	for k, v := range u {
		if old, ok := n.usage[k]; ok {
			if of, ok1 := toFloat(old); ok1 {
				if nf, ok2 := toFloat(v); ok2 {
					_, oi := old.(int64)
					_, ni := v.(int64)
					if oi && ni {
						n.usage[k] = old.(int64) + v.(int64)
					} else {
						n.usage[k] = of + nf
					}
					continue
				}
			}
		}
		n.usage[k] = v
	}
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case float64:
		return t, true
	}
	return 0, false
}

func (n *nodeRun) report(now time.Time) *NodeReport {
	st, _ := n.state.Load().(State)
	r := &NodeReport{State: st, Ports: PortsReport{Inputs: map[string]*PortReport{}, Outputs: map[string]*PortReport{}}}
	if s := n.started.Load(); s != 0 {
		e := n.ended.Load()
		if e == 0 {
			e = now.UnixNano()
		}
		r.DurationMs = (e - s) / int64(time.Millisecond)
	}
	for k, p := range n.ins {
		r.Ports.Inputs[k] = p.report()
	}
	for k, p := range n.outs {
		r.Ports.Outputs[k] = p.report()
	}
	if n.plan != nil && n.plan.Batch != nil {
		var st stream.SlicerStats
		if n.slicer != nil {
			st = n.slicer.Stats()
		}
		b := &BatchReport{Batches: st.Slices, MaxBatchItems: st.Largest, WaitFlushes: st.WaitFlushes, MaxFlushes: st.MaxFlushes,
			EOFFlushes: st.EOFFlushes, HighWaterItems: st.HighWater}
		if st.Slices > 0 {
			b.AvgBatchItems = math.Round(float64(st.Items)/float64(st.Slices)*100) / 100
		}
		r.Batch = b
	}
	n.mu.Lock()
	if len(n.usage) > 0 {
		r.Usage = make(map[string]any, len(n.usage))
		for k, v := range n.usage {
			r.Usage[k] = v
		}
	}
	n.mu.Unlock()
	return r
}

// NodeProgress is one node's live counters in a Snapshot.
type NodeProgress struct {
	ID         string `json:"id"`
	State      State  `json:"state"`
	RecordsIn  int64  `json:"recordsIn"`
	RecordsOut int64  `json:"recordsOut"`
	BytesIn    int64  `json:"bytesIn"`
	BytesOut   int64  `json:"bytesOut"`
}

// Snapshot is a point-in-time view of a run for progress display.
type Snapshot struct {
	Elapsed time.Duration  `json:"elapsed"`
	Nodes   []NodeProgress `json:"nodes"` // plan order, nested nodes after their parent
	Final   bool           `json:"final"`
}
