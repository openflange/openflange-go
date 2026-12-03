package std

import (
	"bytes"
	"context"
	"hash/fnv"
	"io"
	"strconv"
	"sync"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/adapter/starlark"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

// MaxPartitions is the number of outputs of std:partition (p0..p7).
const MaxPartitions = 8

func init() {
	register("split", &pipe{check: checkExpr("expr"), run: runSplit})
	register("partition", &pipe{check: checkPartition, run: runPartition})
	register("merge", &pipe{check: checkMerge, run: runMerge})
}

// std:split — routes each item (unchanged) to `matched` when `expr` is truthy
// and to `unmatched` otherwise.
func runSplit(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	st, err := prepared[*exprState](ctx, n, checkExpr("expr"))
	if err != nil {
		return err
	}
	ev, err := st.start(ctx, nio, n.Inputs["in"].Kind)
	if err != nil {
		return err
	}
	defer ev.close()
	yes, no := nio.Out("matched"), nio.Out("unmatched")
	wantYes, wantNo := nio.Enabled("matched"), nio.Enabled("unmatched")
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		var a, c []stream.Item
		for _, it := range b.All() {
			v, err := ev.eval(ctx, it)
			if err != nil {
				return err
			}
			if v.Truth() {
				if wantYes {
					a = append(a, it)
				}
			} else if wantNo {
				c = append(c, it)
			}
		}
		if len(a) > 0 {
			if err := yes.Write(ctx, stream.NewBatch(a)); err != nil {
				return err
			}
		}
		if len(c) > 0 {
			return no.Write(ctx, stream.NewBatch(c))
		}
		return nil
	})
}

func checkPartition(ctx context.Context, n *adapter.Node) error {
	parts := n.Params.Int("partitions", 0)
	if parts < 1 || parts > MaxPartitions {
		return errs.New(errs.Param, "parameter \"partitions\" must be between 1 and %d", MaxPartitions)
	}
	for i := 0; i < MaxPartitions; i++ {
		name := "p" + strconv.Itoa(i)
		switch on := n.Outputs[name].Enabled; {
		case int64(i) < parts && !on:
			return errs.New(errs.Unconnected, "output %q of std:partition is not connected, but partitions=%d routes items to it", name, parts).
				WithPort(name).WithHint("connect it, or discard it explicitly with `outputs: {%s: {discard: true}}`", name)
		case int64(i) >= parts && on:
			return errs.New(errs.Param, "output %q of std:partition is connected, but partitions=%d never routes items to it", name, parts).
				WithPort(name).WithHint("raise `partitions` or remove the connection")
		}
	}
	st, err := compileExpr(n, "key")
	if err != nil {
		return err
	}
	n.Prepared = st
	return nil
}

// partitionOf maps a canonical key to a partition: a non-negative integer k
// goes to k mod n (normative); every other key by FNV-1a of its canonical
// JSON (implementation-defined, stable across runs).
func partitionOf(canon []byte, n int) int {
	if i := bytes.IndexByte(canon, 'e'); canon[0] >= '0' && canon[0] <= '9' && (i > 0 || string(canon) == "0") {
		if exp, err := strconv.Atoi(string(canon[max(i, 0)+1:])); i < 0 || (err == nil && exp >= 0) {
			m := 0
			digits := canon
			if i > 0 {
				digits = canon[:i]
			}
			for _, d := range digits {
				m = (m*10 + int(d-'0')) % n
			}
			for ; i > 0 && exp > 0 && m != 0; exp-- {
				m = m * 10 % n
			}
			return m
		}
	}
	h := fnv.New64a()
	_, _ = h.Write(canon)
	return int(h.Sum64() % uint64(n))
}

// std:partition — routes each item (unchanged) to output p<partitionOf(key)>.
func runPartition(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	st, err := prepared[*exprState](ctx, n, checkPartition)
	if err != nil {
		return err
	}
	ev, err := st.start(ctx, nio, n.Inputs["in"].Kind)
	if err != nil {
		return err
	}
	defer ev.close()
	parts := int(n.Params.Int("partitions", 1))
	outs := make([]stream.Writer, parts)
	enabled := make([]bool, parts)
	for i := range outs {
		name := "p" + strconv.Itoa(i)
		outs[i], enabled[i] = nio.Out(name), nio.Enabled(name)
	}
	groups := make([][]stream.Item, parts)
	var keyBuf, canon []byte
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		for _, it := range b.All() {
			v, err := ev.eval(ctx, it)
			if err != nil {
				return err
			}
			keyBuf, err = starlark.AppendJSON(keyBuf[:0], v)
			if err != nil {
				return errs.New(errs.Runtime, "item %d: partition key: %s", ev.n, errs.As(err, errs.Runtime).Message)
			}
			if canon, err = canonicalJSON(canon[:0], keyBuf); err != nil {
				return err
			}
			p := partitionOf(canon, parts)
			if enabled[p] {
				groups[p] = append(groups[p], it)
			}
		}
		for p := range groups {
			if len(groups[p]) > 0 {
				items := groups[p]
				groups[p] = nil
				if err := outs[p].Write(ctx, stream.NewBatch(items)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func checkMerge(ctx context.Context, n *adapter.Node) error {
	switch n.Params.String("mode") {
	case "", "interleave", "concat":
		return nil
	}
	return errs.New(errs.Param, "parameter \"mode\" must be \"interleave\" or \"concat\"")
}

// std:merge — combines the producers of the variadic input `in`. Items are
// never decoded. No state is buffered in either mode.
func runMerge(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	ins := nio.Ins("in")
	out := nio.Out("out")
	if n.Params.String("mode") == "concat" || len(ins) <= 1 {
		for _, in := range ins {
			if _, err := stream.Copy(ctx, out, in); err != nil {
				return err
			}
		}
		return nil
	}
	mctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		wmu   sync.Mutex // serialises writes: one goroutine per port at a time
		emu   sync.Mutex
		first error
	)
	fail := func(err error) {
		emu.Lock()
		if first == nil {
			first = err
		}
		emu.Unlock()
		cancel()
	}
	for _, in := range ins {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				b, err := in.Read(mctx)
				if err == io.EOF {
					return
				}
				if err != nil {
					fail(err)
					return
				}
				wmu.Lock()
				err = out.Write(mctx, b)
				wmu.Unlock()
				if err != nil {
					fail(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return first
}
