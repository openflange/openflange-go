# batch-python — a Python process in batch mode

A subprocess pipe pays for every record it exchanges with the runner: a line
to parse, a line to print, a flush. Batch mode replaces that by one line per
*batch*: the manifest declares

```yaml
batch:
  maxItems: 500     # at most 500 records per line
  maxWaitMs: 100    # never hold a record back for more than 100 ms
```

and the script reads one JSON array per line and prints one JSON array per
line (standard library only):

```python
for line in sys.stdin:
    batch = json.loads(line)
    out = [...]                       # one result per record, same order
    print(json.dumps(out), flush=True)
```

```sh
printf '%s\n' '{"id":1,"email":"Alice@Example.COM"}' '{"id":2,"email":"x"}' \
  | openflange run ./examples/batch-python --grant subprocess
# {"id":1,"email":"Alice@Example.COM","domain":"example.com"}
# {"id":2,"email":"x","domain":null}
openflange test ./examples/batch-python
```

Rules of the framing (CLI specification, section 5.1):

- every stdin line is an array of 1 to `maxItems` records;
- **every stdout line is an array**, exactly one per input line (`[]` if a
  batch has no output) — that line is also how the runner knows the batch is
  done, so flush it;
- this pipe declares `cardinality: one-to-one`, so each answer must have
  exactly as many elements as its batch;
- `OPENFLANGE_CONFIG` carries `"batch": {"maxItems": 500, "maxWaitMs": 100, "delivery": "lines"}`.

While the script works on a batch the runner keeps collecting the next one, so
a busy script gets fuller batches without waiting. Measurements are in
`docs/performance.md`.
