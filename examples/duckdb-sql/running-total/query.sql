-- SPDX-License-Identifier: Apache-2.0
-- SQL analytical window functions: every input row comes back, with a running
-- total per customer and the row's rank by amount over the whole dataset.
-- NDJSON in on stdin, NDJSON out on stdout. DuckDB reads ALL of the input
-- before the first row comes out (dataset scope).
COPY (
  SELECT
    customer,
    strftime(day, '%Y-%m-%d') AS day,
    amount,
    sum(amount) OVER (PARTITION BY customer ORDER BY day
                      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
    rank() OVER (ORDER BY amount DESC) AS amount_rank
  FROM read_json_auto('/dev/stdin', format = 'newline_delimited',
                      columns = {customer: 'VARCHAR', day: 'DATE', amount: 'DECIMAL(18,2)'})
  ORDER BY customer, day
) TO '/dev/stdout' (FORMAT json);
