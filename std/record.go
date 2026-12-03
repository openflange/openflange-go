package std

import (
	"context"

	"github.com/openflange/openflange-go/adapter"
	"github.com/openflange/openflange-go/errs"
	"github.com/openflange/openflange-go/stream"
)

func init() {
	register("map", &pipe{check: checkExpr("expr"), run: runMap})
	register("filter", &pipe{check: checkExpr("expr"), run: runFilter})
	register("limit", &pipe{check: checkCount, run: runLimit})
	register("skip", &pipe{check: checkCount, run: runSkip})
	register("select", &pipe{check: checkSelect, run: runSelect})
}

func checkExpr(param string) func(context.Context, *adapter.Node) error {
	return func(ctx context.Context, n *adapter.Node) error {
		st, err := compileExpr(n, param)
		if err != nil {
			return err
		}
		n.Prepared = st
		return nil
	}
}

// std:map — emits the value of `expr` for every item (one-to-one).
func runMap(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	st, err := prepared[*exprState](ctx, n, checkExpr("expr"))
	if err != nil {
		return err
	}
	ev, err := st.start(ctx, nio, n.Inputs["in"].Kind)
	if err != nil {
		return err
	}
	defer ev.close()
	out := nio.Out("out")
	var ar arena
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		for _, it := range b.All() {
			v, err := ev.eval(ctx, it)
			if err != nil {
				return err
			}
			if err := ar.appendJSON(v); err != nil {
				return errs.New(errs.Runtime, "item %d: %s", ev.n, errs.As(err, errs.Runtime).Message)
			}
		}
		return out.Write(ctx, ar.take())
	})
}

// std:filter — keeps items for which `expr` is truthy; the others go to the
// optional output `rejected` (unchanged) when it is connected.
func runFilter(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	st, err := prepared[*exprState](ctx, n, checkExpr("expr"))
	if err != nil {
		return err
	}
	ev, err := st.start(ctx, nio, n.Inputs["in"].Kind)
	if err != nil {
		return err
	}
	defer ev.close()
	out, rej := nio.Out("out"), nio.Out("rejected")
	wantRej := nio.Enabled("rejected")
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		keep := make([]stream.Item, 0, b.Len())
		var drop []stream.Item
		for _, it := range b.All() {
			v, err := ev.eval(ctx, it)
			if err != nil {
				return err
			}
			if v.Truth() {
				keep = append(keep, it) // raw pass-through: no re-encoding
			} else if wantRej {
				drop = append(drop, it)
			}
		}
		if err := out.Write(ctx, stream.NewBatch(keep)); err != nil {
			return err
		}
		if len(drop) > 0 {
			return rej.Write(ctx, stream.NewBatch(drop))
		}
		return nil
	})
}

func checkCount(ctx context.Context, n *adapter.Node) error {
	if n.Params.Int("count", -1) < 0 {
		return errs.New(errs.Param, "parameter \"count\" must be an integer >= 0")
	}
	return nil
}

// std:limit — passes the first `count` items, then stops reading (upstream
// is told that nobody reads any more). Items are never decoded.
func runLimit(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	left := n.Params.Int("count", 0)
	if left == 0 {
		return nil
	}
	out := nio.Out("out")
	err := eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		if int64(b.Len()) > left {
			b = b.Slice(0, int(left))
		}
		left -= int64(b.Len())
		if err := out.Write(ctx, b); err != nil {
			return err
		}
		if left == 0 {
			return errStop
		}
		return nil
	})
	if err == errStop {
		return nil
	}
	return err
}

var errStop = errs.New(errs.Runtime, "stop")

// std:skip — drops the first `count` items and passes the rest undecoded.
func runSkip(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	skip := n.Params.Int("count", 0)
	out := nio.Out("out")
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		if skip > 0 {
			if int64(b.Len()) <= skip {
				skip -= int64(b.Len())
				return nil
			}
			b = b.Slice(int(skip), b.Len())
			skip = 0
		}
		return out.Write(ctx, b)
	})
}

func checkSelect(ctx context.Context, n *adapter.Node) error {
	fields, ok := n.Params.Strings("fields")
	if !ok || len(fields) == 0 {
		return errs.New(errs.Param, "parameter \"fields\" must be a non-empty list of field names")
	}
	seen := map[string]bool{}
	for _, f := range fields {
		if seen[f] {
			return errs.New(errs.Param, "parameter \"fields\" lists %q twice", f)
		}
		seen[f] = true
	}
	n.Prepared = fields
	return nil
}

// std:select — keeps only the listed top-level fields, in the listed order.
// Field values are copied as raw bytes (lossless); missing fields are omitted.
func runSelect(ctx context.Context, n *adapter.Node, nio *adapter.IO) error {
	fields, err := prepared[[]string](ctx, n, checkSelect)
	if err != nil {
		return err
	}
	out := nio.Out("out")
	var ordinal int64
	picked := make([]stream.Field, 0, len(fields))
	scratch := make([]stream.Field, 0, 16)
	return eachBatch(ctx, nio.In("in"), func(b stream.Batch) error {
		buf := make([]byte, 0, b.Bytes())
		ends := make([]int, 0, b.Len())
		for _, it := range b.All() {
			ordinal++
			fs, isObj, err := it.AppendFields(scratch)
			scratch = fs[:0]
			if err != nil {
				return err
			}
			if !isObj {
				return errs.New(errs.Runtime, "item %d: std:select needs JSON objects, got %s", ordinal, clip(it))
			}
			picked = picked[:0]
			for _, name := range fields {
				for i := range fs {
					if fs[i].Name == name {
						picked = append(picked, fs[i])
						break
					}
				}
			}
			buf = stream.AppendObject(buf, picked)
			ends = append(ends, len(buf))
		}
		return out.Write(ctx, sliceBatch(buf, ends))
	})
}

func sliceBatch(buf []byte, ends []int) stream.Batch {
	items := make([]stream.Item, len(ends))
	start := 0
	for i, end := range ends {
		items[i] = stream.Raw(buf[start:end:end])
		start = end
	}
	return stream.NewBatch(items)
}

func clip(it stream.Item) string {
	s := it.String()
	if len(s) > 60 {
		return s[:60] + "…"
	}
	return s
}
