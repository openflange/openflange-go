# Performance

Numbers on this page were measured, not estimated. They are single runs on a
shared virtual machine and vary by ±30 % between runs; treat them as orders
of magnitude.

- Machine: AMD EPYC 9655P, 8 virtual CPUs (`GOMAXPROCS=8`), 16 GB RAM, Linux 6.12, amd64
- Go 1.27.1, `go test -run '^$' -bench . -benchtime 2s .` (2026-12-03)
- Input: 100,000 records of ≈118 bytes each
  (`{"id":…,"name":…,"email":…,"age":…,"score":…,"tags":[…],"active":…}`),
  already in memory; outputs are discarded.

| Benchmark | What it measures | records/s | allocs/record |
|---|---|---:|---:|
| `NDJSONDecode` | bytes → validated items (UTF-8 + JSON check) | 2,070,000 | 0.02 |
| `NDJSONEncode` | items → bytes | 9,500,000 | 0.004 |
| `PipelinePassthrough3` | `skip` → `limit` → `merge`, no item is decoded | 207,000,000 | 0.002 |
| `PipelineStd3` | `filter` (Starlark expr) → `select` → `skip 0` | 983,000 | 3.0 |
| `Broadcast2` | one producer, two consuming nodes (`select`, `filter`) | 1,150,000 | 2.0 |
| `PipelineStarlark3` | three `std:map` expression nodes | 390,000 | 18 |
| `WindowTumbling` | `std:window`, size 100 | 4,390,000 | 0.12 |
| `WindowSlidingPartitioned` | `std:window`, size 10, step 5, `partitionBy` | 467,000 | 5.4 |
| `EmailFixture` | `lowercase` → `mask-email` (reference Starlark script) | 54,000 | 164 |

| Benchmark | ns/call | allocs/call |
|---|---:|---:|
| `FuncCall` — `lowercase` as a scalar function (direct Starlark call) | 1,130 | 8 |
| `FuncCallStreaming` — `std:select` through the streaming path | 1,630 | 3 |

HTTP Pipe Protocol round trips (`bench_http_test.go`, same machine and
input, three runs each): the client adapter opens a session on an in-process
`httpserver` over loopback TCP, POSTs the 100,000 records and reads the
output back — definition, session, two NDJSON streams and the status per
iteration.

| Benchmark | Remote pipe | records/s | MB/s | allocs/record |
|---|---|---:|---:|---:|
| `HTTPRoundTripPassthrough` | `std:skip` (count 0) | 1,070,000 – 1,140,000 | 127 – 134 | 0.07 |
| `HTTPRoundTripFilter` | `std:filter` (Starlark expression) | 740,000 – 970,000 | 87 – 115 | 3.1 |

For comparison, a local three-node pipeline with the same filter
(`PipelineStd3`) runs at about 620,000 – 980,000 records/s: on loopback the
protocol costs one NDJSON encode and decode per direction and is not the
bottleneck for pipes that look at their items. One earlier run of the
passthrough benchmark on the busy machine measured 606,000 records/s.
Each iteration allocates ≈ 58 MiB in total for ≈ 11 MiB of records (items
are copied when they are decoded from the socket on both sides).

Other measurements:

- **Two processes over HTTP** (`TestServeLargeStreamBoundedMemory`):
  1,200,000 records (90 MiB) from `openflange run http://127.0.0.1:…/pipes/lowercase`
  through a separate `openflange serve` process and back to stdout in 2.1 –
  3.0 s (≈ 400,000 – 570,000 records/s, 30 – 43 MiB/s); peak resident memory
  22 – 24 MiB in the client and 27 MiB in the server.

- **Start-up**: `openflange version` takes 14–18 ms wall time including
  process creation (measured by `TestVersionAndStartup`); `version` and
  `help` do not build the engine.
- **1M-record test** (`TestLargeStreamThreeNodes`: `filter` → `select` →
  `map`, 1,050,000 records): 1.3 s (≈ 807,000 records/s) without the race
  detector, ≈ 13 s with it; heap growth during the run 2–9 MiB, every edge
  buffer at or below its capacity.
- **Slow branch** (`TestBoundedMemoryFastSourceSlowBranch`): ≈ 61 MiB pushed
  through a broadcast with one consumer sleeping 3 ms per batch; heap growth
  4–5 MiB, the edge in front of the slow branch sits at its capacity (8
  batches) and never above.

## How the hot path is built

- **Batches, not items.** Edges carry immutable batches of up to 256 items;
  a bounded pipe holds 64 batches by default (`runner.Options.PipeCapacity`).
  Backpressure is a blocked channel send.
- **Items are bytes.** An item is the original JSON text. Passthrough pipes
  (`limit`, `skip`, `merge`, `discard`, broadcast, the runner's own plumbing)
  never look inside, which is also what keeps large integers and decimals
  exact.
- **One arena per batch.** The NDJSON reader copies lines into 16 KiB chunks
  and Starlark/`select` outputs are encoded into one buffer per batch, so the
  allocation count does not grow with the number of records.
- **Compile once.** Starlark programs are compiled at validation time; each
  node execution reuses one interpreter thread.
- **Decode what is used.** For an expression that only indexes the item with
  literal keys (`item["age"] >= 21`), only those members are decoded, into a
  dict that is reused for the next record.
- **Direct wiring.** An edge with a single consumer needs no forwarding
  goroutine; pipeline inputs and outputs are attached straight to the nodes.

## Profiling findings

The 3-node standard pipeline was profiled with `pprof` (CPU and allocations)
and the top avoidable costs were removed:

| Finding | Fix | Effect on `PipelineStd3` |
|---|---|---|
| Every record was decoded into a full Starlark dict although the expression read one member (58 % of allocated bytes in `hashtable.init`/`NewDict`) | member projection with a reused dict | 363k → ≈ 790k records/s |
| `Item.Fields` allocated a string per member name and a slice per item (72 % of allocations after the first fix) | names alias the immutable item bytes; `AppendFields` reuses the slice | 17 → 4 allocs/record |
| The NDJSON reader allocated one buffer per line | shared 16 KiB arenas | 1.04 → 0.02 allocs/record in `NDJSONDecode` |
| A scalar `Func.Call` always crossed two goroutines | direct call for expression pipes | 1.1 µs per call; the streaming path costs 1.6 µs once warm (and tens of µs for the first calls) |

Before these changes the table read: `PipelineStd3` 363,000 records/s at 44
allocs/record; `Broadcast2` 292,000 at 45; `PipelineStarlark3` 320,000 at 44.

The 1M-record test itself (`go test ./runner -run TestLargeStream
-cpuprofile … -memprofile …`) was profiled after the fixes. CPU: 31 % in
`starlark.(*Function).CallInternal` (interpreting the two expressions), most
of the rest in the garbage collector and scheduler. Allocated bytes: 55 % in
`CallInternal` (go.starlark.net allocates the locals and operand stack of
every call, about 550 bytes per call), 14 % in the test's own data
generator, 10 % in the dict iteration of the `map` expression, 10 % in
`std:select`'s output encoding. Nothing of the runner's plumbing appears
above 3 %.

What remains, and why it was left:

- **The per-call frame of go.starlark.net** is the largest remaining
  allocation. Removing it means patching or replacing the interpreter; not
  done.

- **Starlark interpretation** dominates anything that runs a script per
  record. The reference `mask-email` script walks every code point of every
  address in interpreted code (≈ 160 allocations per record). That is the
  price of a portable, sandboxed language; pipes that need more should be
  builtins.
- **Validation on decode.** The reader checks UTF-8 and JSON syntax for every
  line (two passes) so that malformed data fails at the edge of the system
  with `E_FORMAT`. Correctness was preferred over merging the passes.
- **Subprocess pipes** are bounded by the child process and by pipe I/O, not
  by the runner.

Reproduce:

```sh
go test -run '^$' -bench . -benchtime 2s .
go test -run '^$' -bench PipelineStd3 -cpuprofile cpu.out -memprofile mem.out .
go tool pprof -top cpu.out
```
